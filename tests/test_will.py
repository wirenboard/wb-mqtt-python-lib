"""
Last Will: the broker puts the error on the will device when the link breaks, the client puts its own error
back after reconnect, close() leaves the device as it was.
"""

# pytest injects fixtures by argument name
# pylint: disable=redefined-outer-name

from typing import Any, AsyncIterator, Awaitable, Callable

import pytest

from tests.broker import (
    DeadLinkProxy,
    MosquittoBroker,
    read_retained,
    wait_or_dump,
    wait_retained,
    wait_until,
    watch_messages,
)
from tests.conftest import ConnectClient
from wb_mqtt_lib import Client, ControlErrorFlags, InvalidNameError, Will

BRIDGE_META = b'{"driver": "test-service"}'
WILL_TOPIC = "/devices/bridge/meta/error"

ConnectWithWill = Callable[[Will], Awaitable[tuple[DeadLinkProxy, Client]]]


@pytest.fixture
async def connect_with_will(broker: MosquittoBroker) -> AsyncIterator[ConnectWithWill]:
    """
    Factory of clients with a will, each connected through its own DeadLinkProxy, which can break the link.
    """
    opened: list[tuple[DeadLinkProxy, Client]] = []

    async def factory(will: Will) -> tuple[DeadLinkProxy, Client]:
        proxy = DeadLinkProxy(broker.port)
        await proxy.start()
        client = Client("test-service", proxy.get_url(), will=will)
        opened.append((proxy, client))
        await wait_or_dump(client.connect(), timeout=5)
        return proxy, client

    yield factory
    for proxy, client in opened:
        await wait_or_dump(client.close(), timeout=10)
        await proxy.close()


@pytest.mark.parametrize(
    "will, letters",
    [
        (Will("bridge"), b"r"),
        (Will("bridge", error=ControlErrorFlags.READ | ControlErrorFlags.WRITE), b"rw"),
    ],
    ids=["READ by default", "READ and WRITE"],
)
async def test_broken_link_puts_the_will_on_the_device_and_reconnect_erases_it(
    broker: MosquittoBroker, connect_with_will: ConnectWithWill, will: Will, letters: bytes
) -> None:
    """
    The device has no error. The link breaks without DISCONNECT, and the broker publishes the letters
    of the will on the device. After reconnect the client erases them. The next connection carries the will
    again.
    """
    proxy, client = await connect_with_will(will)
    await client.create_device("bridge")

    for _ in range(2):
        await proxy.drop(client)
        await wait_retained(
            broker.port, "/devices/bridge/#", {"/devices/bridge/meta": BRIDGE_META, WILL_TOPIC: letters}
        )
        await proxy.restore(client)
        await wait_retained(broker.port, "/devices/bridge/#", {"/devices/bridge/meta": BRIDGE_META})


async def test_session_taken_over_gets_the_will_before_the_erasure(
    broker: MosquittoBroker, connect: ConnectClient, connect_with_will: ConnectWithWill
) -> None:
    """
    The client notices a broken link before the broker does and connects again with the same client id.
    The broker publishes the will of the old connection when the new one takes the session over, before
    CONNACK. The client erases it after CONNACK.
    """
    proxy, client = await connect_with_will(Will("bridge"))
    await client.create_device("bridge")
    messages = await watch_messages(connect, WILL_TOPIC)

    await proxy.drop_client_side(client)
    await wait_until(lambda: len(messages) == 2, timeout=10)

    assert [message.payload for message in messages] == [b"r", b""]
    assert await read_retained(broker.port, "/devices/bridge/#") == {"/devices/bridge/meta": BRIDGE_META}


async def test_reconnect_puts_the_own_error_back_over_the_will(
    broker: MosquittoBroker, connect_with_will: ConnectWithWill
) -> None:
    """
    The service set WRITE on the device. The will «r» replaces it while the link is down, and after reconnect
    the device has «w» again.
    """
    proxy, client = await connect_with_will(Will("bridge"))
    device = await client.create_device("bridge")
    await device.set_error(ControlErrorFlags.WRITE)
    await wait_retained(broker.port, WILL_TOPIC, {WILL_TOPIC: b"w"})

    await proxy.drop(client)
    await wait_retained(broker.port, WILL_TOPIC, {WILL_TOPIC: b"r"})
    await proxy.restore(client)
    # raw.publish goes through the same queue after the replay. When it returns, an erasure after the replay
    # would be in the broker already
    await client.raw.publish("/test/sync", "1")

    assert await read_retained(broker.port, WILL_TOPIC) == {WILL_TOPIC: b"w"}
    assert device.error == ControlErrorFlags.WRITE


async def test_close_does_not_publish_the_will(broker: MosquittoBroker, connect: ConnectClient) -> None:
    """
    close() disconnects cleanly. The device stays in the broker without an error, the other client sees
    no message in the error topic.
    """
    client = Client("test-service", broker.get_url(), will=Will("bridge"))
    await wait_or_dump(client.connect(), timeout=5)
    await client.create_device("bridge")
    watcher = await connect("watcher")
    messages: list = []
    await watcher.raw.subscribe(WILL_TOPIC, messages.append)

    await wait_or_dump(client.close(), timeout=5)
    # A round trip through the broker, the will would come before it
    await watcher.raw.read("/devices/bridge/#")

    assert not messages
    assert await read_retained(broker.port, "/devices/bridge/#") == {"/devices/bridge/meta": BRIDGE_META}


@pytest.mark.parametrize("removed", [False, True], ids=["never created", "removed"])
async def test_will_on_a_device_that_is_not_own_stays_until_create_device(
    broker: MosquittoBroker, connect_with_will: ConnectWithWill, removed: bool
) -> None:
    """
    The will device was never created or the service removed it. The broker publishes the will on a lone
    error topic, and the client leaves it after reconnect. create_device of the name erases it as a leftover.
    """
    proxy, client = await connect_with_will(Will("bridge"))
    if removed:
        await (await client.create_device("bridge")).remove()

    await proxy.drop(client)
    await wait_retained(broker.port, "/devices/bridge/#", {WILL_TOPIC: b"r"})
    await proxy.restore(client)
    # raw.publish goes through the same queue after the replay. When it returns, an erasure after the replay
    # would be in the broker already
    await client.raw.publish("/test/sync", "1")
    assert await read_retained(broker.port, "/devices/bridge/#") == {WILL_TOPIC: b"r"}

    await client.create_device("bridge")
    await wait_retained(broker.port, "/devices/bridge/#", {"/devices/bridge/meta": BRIDGE_META})


@pytest.mark.parametrize(
    "build, error",
    [
        (lambda: Will("a" * 65536), InvalidNameError),
        (lambda: Will("bridge", error=ControlErrorFlags.NONE), ValueError),
        (lambda: Will("bridge", error="r"), TypeError),
        (lambda: Client("test-service", will="bridge"), TypeError),
    ],
    ids=["name too long", "no error", "error not flags", "will not Will"],
)
def test_will_rejects_wrong_arguments(build: Callable[[], Any], error: type[Exception]) -> None:
    """
    A name that makes the error topic longer than the broker takes is an invalid name. A will without
    an error would erase the error of the device. A wrong type is an error in the code of the service.
    Other invalid names are in test_invalid_name_is_refused_before_the_broker_hears_of_it.
    """
    with pytest.raises(error):
        build()
