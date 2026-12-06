"""
Deadlocks: handlers that wait, publish and subscribe, RPC calls inside handlers and methods, races around
timeouts.
"""

import asyncio
import random
from typing import Any, Awaitable, Callable

import pytest

from tests.broker import MosquittoBroker, echo, get_internals, wait_or_dump, wait_until
from tests.conftest import ConnectClient
from wb_mqtt_lib import Client, Control, ControlType, Message
from wb_mqtt_lib._convention import topics


@pytest.mark.parametrize(
    "call, expected",
    [
        ("get_control of a new device", 42),
        ("command and wait for the driver", True),
        ("raw.read", {"/config/threshold": b"7"}),
        ("rpc call", {"n": 1}),
    ],
    ids=["get_control of a new device", "command and wait for the driver", "raw.read", "rpc call"],
)
async def test_handler_waits_for_the_broker_inside_itself(
    driver: Client, client: Client, call: str, expected: object
) -> None:
    """
    A handler of a message from the broker waits for the broker in its turn. It subscribes to a new device,
    waits for the reply to a command, reads retained topics or waits for the reply to an RPC call, which
    comes as a message from the broker too.
    """
    device = await driver.create_device("dev")
    trigger = await device.create_control("trigger", ControlType.VALUE, value=0)
    relay = await device.create_control("relay", ControlType.SWITCH, value=False)

    async def apply(control: Control, value: Any) -> None:
        await control.set_value(value)

    relay.on_command(apply)
    await driver.rpc.add_method("svc", "Echo", echo)
    await (await driver.create_device("other")).create_control("temp", ControlType.VALUE, value=42)
    await driver.raw.publish("/config/threshold", "7", retain=True)
    remote_trigger = await client.get_control("dev/trigger")
    remote_relay = await client.get_control("dev/relay")

    async def command_and_wait() -> Any:
        await remote_relay.set_value(True)
        return await remote_relay.wait_value(True, timeout=5)

    async def get_new_device() -> Any:
        return (await client.get_control("other/temp")).value

    calls = {
        "get_control of a new device": get_new_device,
        "command and wait for the driver": command_and_wait,
        "raw.read": lambda: client.raw.read("/config/#"),
        "rpc call": lambda: client.rpc.call("driver", "svc", "Echo", {"n": 1}, timeout=5),
    }
    result = asyncio.get_running_loop().create_future()

    async def on_trigger(_control: Control, value: Any, _previous: Any) -> None:
        if value == 1:
            result.set_result(await calls[call]())

    remote_trigger.on_value(on_trigger)
    await trigger.set_value(1)

    assert await wait_or_dump(result, timeout=6) == expected


async def test_concurrent_subscribe_and_unsubscribe_on_one_topic(
    broker: MosquittoBroker, client: Client
) -> None:
    """
    The broker subscription stays while at least one handler is left, and is gone with the last one.

    Every handler of the second batch gets the message once, none of the first.
    """
    received: list[tuple[str, int]] = []

    def get_handlers(batch: str, count: int) -> list[Callable[[Message], None]]:
        return [lambda message, index=index: received.append((batch, index)) for index in range(count)]

    first_batch, second_batch = get_handlers("first", 20), get_handlers("second", 20)
    await wait_or_dump(
        asyncio.gather(*(client.raw.subscribe("/race/topic", handler) for handler in first_batch)),
        timeout=5,
    )
    await wait_or_dump(
        asyncio.gather(
            *(client.raw.subscribe("/race/topic", handler) for handler in second_batch),
            *(client.raw.unsubscribe(handler) for handler in first_batch),
        ),
        timeout=5,
    )
    await client.raw.publish("/race/topic", "x")
    await wait_until(lambda: len(received) == 20)

    await asyncio.sleep(0.2)
    assert sorted(received) == [("second", index) for index in range(20)]
    await asyncio.gather(*(client.raw.unsubscribe(handler) for handler in second_batch))
    assert get_internals(client)["subscriptions"] == 0
    assert broker.get_unsubscriptions() == ["/race/topic"]


@pytest.mark.parametrize("seed", range(3))
async def test_wait_value_racing_its_timeout(client: Client, level: Control, seed: int) -> None:
    """
    Values arrive around the timeout.

    Each wait either returns the value or raises TimeoutError, none hangs.
    """
    rng = random.Random(seed)
    outcomes = {"value": 0, "timeout": 0}

    async def one_round(target: int) -> None:
        delay = rng.uniform(0.0, 0.02)
        asyncio.get_running_loop().call_later(delay, lambda: client.start_task(level.set_value(target)))
        try:
            await level.wait_value(target, timeout=0.01)
            outcomes["value"] += 1
        except TimeoutError:
            outcomes["timeout"] += 1

    for target in range(1, 101):
        await wait_or_dump(one_round(target), timeout=2)

    assert sum(outcomes.values()) == 100
    assert get_internals(client)["waits"] == 0


async def test_many_handlers_get_one_new_device_at_once(
    driver: Client, client: Client, level: Control
) -> None:
    """
    Twenty handlers ask for the same new device inside their handlers, the client reads the device once.
    """
    await (await driver.create_device("other")).create_control("temp", ControlType.VALUE, value=42)
    found = []

    def make_handler() -> Callable[[Control, Any, Any], Awaitable[None]]:
        async def handler(_control: Control, value: Any, _previous: Any) -> None:
            if value == 1:
                found.append((await client.get_control("other/temp")).value)

        return handler

    for _ in range(20):
        level.on_value(make_handler())
    subscriptions_before = get_internals(client)["subscriptions"]
    await level.set_value(1)

    await wait_until(lambda: len(found) == 20)
    assert found == [42] * 20
    assert get_internals(client)["subscriptions"] == subscriptions_before + len(topics.watch_filters("other"))


async def test_command_handler_creates_and_removes_a_device(connect: ConnectClient, client: Client) -> None:
    """
    create_device waits for the broker inside a handler, the read loop keeps going meanwhile.
    """
    rebuild = await (await client.create_device("dev")).create_control("rebuild", ControlType.PUSHBUTTON)
    done = []

    async def on_rebuild(_control: Control, _value: Any) -> None:
        device = await client.create_device("built")
        await device.create_control("ch1", ControlType.VALUE, value=len(done))
        await device.remove()
        done.append(True)

    rebuild.on_command(on_rebuild)
    user = await connect("user")
    for _ in range(5):
        await user.raw.publish("/devices/dev/controls/rebuild/on", "1")

    await wait_until(lambda: len(done) == 5, timeout=10)


async def test_rpc_methods_call_each_other_on_one_connection(client: Client) -> None:
    """
    A method of the client calls another method of the same client and waits for it, the caller is the same
    client too. Twenty such chains run at once.
    """

    # Timeouts of the calls are longer than the wait of the test. A deadlock ends with a dump of the tasks.
    async def outer(params: Any) -> Any:
        middle = await client.rpc.call(client.driver, "svc", "Middle", params, timeout=60)
        return {"outer": middle}

    async def middle(params: Any) -> Any:
        return {"middle": await client.rpc.call(client.driver, "svc", "Inner", params, timeout=60)}

    async def inner(params: Any) -> Any:
        await asyncio.sleep(0.01)
        return params["n"]

    for name, handler in [("Outer", outer), ("Middle", middle), ("Inner", inner)]:
        await client.rpc.add_method("svc", name, handler)
    calls = [client.rpc.call(client.driver, "svc", "Outer", {"n": n}, timeout=60) for n in range(20)]

    assert await wait_or_dump(asyncio.gather(*calls), timeout=30) == [
        {"outer": {"middle": n}} for n in range(20)
    ]


@pytest.mark.parametrize("seed", range(3))
async def test_rpc_reply_racing_its_timeout(driver: Client, client: Client, seed: int) -> None:
    """
    Replies come around the timeout of their calls. The timeout is two round trips of a call on this machine,
    the server answers after up to four of them. Some replies come in time and some come late.

    Each call either returns its own result or raises TimeoutError, none hangs and none keeps a record.
    """
    rng = random.Random(seed)

    async def late_echo(params: Any) -> Any:
        await asyncio.sleep(params["delay"])
        return params["n"]

    await driver.rpc.add_method("svc", "Late", late_echo)
    loop = asyncio.get_running_loop()
    round_trips = []
    for n in range(5):
        started = loop.time()
        await client.rpc.call("driver", "svc", "Late", {"n": n, "delay": 0}, timeout=5)
        round_trips.append(loop.time() - started)
    round_trip = max(round_trips)
    outcomes = {"value": 0, "timeout": 0}

    async def one_round(n: int) -> None:
        params = {"n": n, "delay": rng.uniform(0.0, 4 * round_trip)}
        try:
            assert await client.rpc.call("driver", "svc", "Late", params, timeout=2 * round_trip) == n
            outcomes["value"] += 1
        except TimeoutError:
            outcomes["timeout"] += 1

    for n in range(100):
        await wait_or_dump(one_round(n), timeout=5)

    assert outcomes["value"] > 0 and outcomes["timeout"] > 0, outcomes
    await wait_until(lambda: get_internals(driver)["rpc requests"] == 0)
    assert get_internals(client)["rpc calls"] == 0
