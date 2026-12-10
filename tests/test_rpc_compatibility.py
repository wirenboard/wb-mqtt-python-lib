"""
Compatibility with python3-mqttrpc: its client calls a method of the library, the library calls its server.

The package is in Build-Depends, a build without it fails. A local run without it skips these tests.
"""

import asyncio
import threading
from typing import Any

import paho.mqtt.client as paho
import pytest

from tests.broker import HOST, MosquittoBroker, echo
from wb_mqtt_lib import Client, Message, RpcError, RpcErrorCode

mqttrpc = pytest.importorskip("mqttrpc")
mqttrpc_client = pytest.importorskip("mqttrpc.client")
mqttrpc_manager = pytest.importorskip("mqttrpc.manager")


def call_with_mqttrpc(port: int, driver: str, method: str, params: Any) -> Any:
    """
    A call through the client of python3-mqttrpc on paho with its own thread, as the CLI mqtt-rpc-client
    makes it.
    """
    connected = threading.Event()
    mqtt = paho.Client(paho.CallbackAPIVersion.VERSION2, client_id="mqttrpc/test")
    rpc = mqttrpc_client.TMQTTRPCClient(mqtt)
    mqtt.on_connect = lambda *args: connected.set()
    mqtt.on_message = rpc.on_mqtt_message
    mqtt.connect(HOST, port)
    mqtt.loop_start()
    try:
        assert connected.wait(5)
        return rpc.call(driver, "svc", method, params, timeout=5)
    finally:
        mqtt.disconnect()
        mqtt.loop_stop()


async def test_server_answers_the_client_of_python_mqttrpc(broker: MosquittoBroker, driver: Client) -> None:
    """
    The client of python3-mqttrpc takes the result, the errors and -32601 of a method of the library.
    """

    async def refuse(_params: Any) -> Any:
        raise RpcError(1000, "Refused", "busy")

    await driver.rpc.add_method("svc", "Echo", echo)
    await driver.rpc.add_method("svc", "Refuse", refuse)

    assert await asyncio.to_thread(call_with_mqttrpc, broker.port, "driver", "Echo", {"a": [1]}) == {"a": [1]}
    for method, code in [("Refuse", 1000), ("Missing", -32601)]:
        with pytest.raises(mqttrpc_client.MQTTRPCError) as raised:
            await asyncio.to_thread(call_with_mqttrpc, broker.port, "driver", method, {})
        assert raised.value.code == code


async def test_client_calls_a_server_of_python_mqttrpc(driver: Client, client: Client) -> None:
    """
    A server on AMQTTRPCResponseManager, as wb-diag-collect has it, takes the request of the library and
    its answers come back as the result and RpcError.
    """
    dispatcher = mqttrpc.Dispatcher()

    async def add(a: int, b: int) -> int:
        return a + b

    async def fail() -> None:
        raise ValueError("failed")

    dispatcher[("svc", "add")] = add
    dispatcher[("svc", "fail")] = fail

    async def serve(message: Message) -> None:
        _, _, _, _, service, method, _ = message.topic.split("/")
        response = await mqttrpc_manager.AMQTTRPCResponseManager.handle(
            message.payload, service, method, dispatcher
        )
        await driver.raw.publish(f"{message.topic}/reply", response.json)

    for method in ("add", "fail"):
        await driver.raw.subscribe(f"/rpc/v1/legacy/svc/{method}/+", serve)

    assert await client.rpc.call("legacy", "svc", "add", {"a": 2, "b": 3}, timeout=5) == 5
    with pytest.raises(RpcError) as raised:
        await client.rpc.call("legacy", "svc", "fail", timeout=5)
    assert raised.value.code == RpcErrorCode.SERVER_ERROR
    assert raised.value.data["message"] == "failed"
