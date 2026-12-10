"""
client.rpc: calls, methods, announcements, malformed messages, lost links and close(). The compatibility with
python3-mqttrpc is in test_rpc_compatibility.py.
"""

import asyncio
import json
from typing import Any

import pytest

from tests.broker import (
    INVALID_NAMES,
    DeadLinkProxy,
    MosquittoBroker,
    echo,
    get_erased_topics,
    get_internals,
    hold_end_markers,
    read_retained,
    restart_broker,
    wait_or_dump,
    wait_retained,
    wait_until,
    watch_messages,
)
from tests.conftest import ConnectClient
from wb_mqtt_lib import (
    AlreadyCreatedError,
    BrokerDisconnectedError,
    Client,
    ClientClosedError,
    InvalidNameError,
    Message,
    RpcError,
    RpcErrorCode,
)

ECHO = "/rpc/v1/driver/svc/Echo"


async def serve_raw(server: Client, method: str, replies: list[Any]) -> list[dict]:
    """
    Serve /rpc/v1/fake/svc/<method> through client.raw. Each request gets the replies in order. A dict reply
    gets the id of the request unless it has an id of its own, a str goes as it is. Returns the requests
    as they came.
    """
    requests: list[dict] = []

    async def on_request(message: Message) -> None:
        request = json.loads(message.payload)
        requests.append(request)
        for reply in replies:
            payload = reply if isinstance(reply, str) else json.dumps({"id": request["id"], **reply})
            await server.raw.publish(f"{message.topic}/reply", payload)

    await server.raw.subscribe(f"/rpc/v1/fake/svc/{method}/+", on_request)
    return requests


async def send_request(sender: Client, topic: str, payload: str) -> list[bytes]:
    """
    Publish a raw request to topic/<sender id> and collect the replies to it.
    """
    replies: list[bytes] = []
    request_topic = f"{topic}/raw-sender"
    await sender.raw.subscribe(f"{request_topic}/reply", lambda message: replies.append(message.payload))
    await sender.raw.publish(request_topic, payload)
    return replies


# ------------------------------------------------------------
# Calls
# ------------------------------------------------------------


@pytest.mark.parametrize("params", [{"a": 1, "nested": {"list": [1, "x"]}}, [1, 2, "three"]])
async def test_call_returns_the_result(driver: Client, client: Client, params: Any) -> None:
    """
    A method of another client gets a dict or a list as it was sent, and its result comes back.
    """
    await driver.rpc.add_method("svc", "Echo", echo)

    assert await client.rpc.call("driver", "svc", "Echo", params, timeout=5) == params


async def test_call_without_params_sends_an_empty_object(driver: Client, client: Client) -> None:
    """
    Go servers answer -32602 to a request without params. The request carries {} and only id and params.
    """
    requests = await serve_raw(driver, "Get", [{"result": 1}])

    assert await client.rpc.call("fake", "svc", "Get", timeout=5) == 1
    assert requests == [{"id": 1, "params": {}}]


async def test_parallel_calls_find_their_replies_over_one_subscription(
    broker: MosquittoBroker, driver: Client, client: Client
) -> None:
    """
    Calls in flight at once get their own results, the later calls answered first. The client subscribes
    to the replies once.
    """

    async def slow_echo(params: Any) -> Any:
        await asyncio.sleep(0.01 * (20 - params["index"]))
        return params["index"]

    await driver.rpc.add_method("svc", "Slow", slow_echo)
    calls = [client.rpc.call("driver", "svc", "Slow", {"index": index}, timeout=5) for index in range(20)]

    assert await wait_or_dump(asyncio.gather(*calls), timeout=10) == list(range(20))
    reply_filters = [item for item, _ in broker.get_subscriptions() if item.endswith("/reply")]
    assert reply_filters == [f"/rpc/v1/+/+/+/{client._client_id}/reply"]  # pylint: disable=protected-access
    assert get_internals(client)["rpc calls"] == 0


@pytest.mark.parametrize(
    "reply, expected",
    [
        ({"result": {"x": 1}}, {"x": 1}),
        ({"error": None, "result": [1]}, [1]),
        ({"result": None, "error": None}, None),
        ({}, None),
        ({"result": False}, False),
    ],
    ids=["go", "cpp", "python null", "no result", "false"],
)
async def test_call_takes_every_form_of_success(
    driver: Client, client: Client, reply: dict, expected: Any
) -> None:
    """
    Go leaves out error, C++ and Python send it as null. A null result or none at all is a result too.
    """
    await serve_raw(driver, "Get", [reply])

    assert await client.rpc.call("fake", "svc", "Get", timeout=5) == expected


@pytest.mark.parametrize(
    "error, expected",
    [
        (
            {"code": -32000, "message": "Server error", "data": "port-busy"},
            (-32000, "Server error", "port-busy"),
        ),
        ({"code": 1000, "message": "Not found"}, (1000, "Not found", None)),
        ({"code": "x", "message": 5, "data": {"type": "E"}}, (None, "5", {"type": "E"})),
        ("broken", (None, "broken", None)),
    ],
    ids=["cpp", "no data", "odd fields", "string"],
)
async def test_error_reply_raises_rpc_error_at_once(
    driver: Client, client: Client, error: Any, expected: tuple
) -> None:
    """
    An error of any form with the id of the call ends the call with RpcError before its timeout.
    """
    await serve_raw(driver, "Get", [{"error": error}])

    with pytest.raises(RpcError) as raised:
        await wait_or_dump(client.rpc.call("fake", "svc", "Get", timeout=30), timeout=5)
    assert (raised.value.code, raised.value.message, raised.value.data) == expected


async def test_replies_that_belong_to_no_call_are_ignored(driver: Client, client: Client) -> None:
    """
    A reply without JSON, without an id, with another id or with an id of another type does not end the call,
    the reply after them does.
    """
    replies: list[Any] = [
        "not json",
        '{"result": 1}',
        {"result": 2, "id": 999},
        '{"result": 3, "id": "1"}',
        '{"result": 4, "id": true}',
    ]
    await serve_raw(driver, "Get", [*replies, {"result": "mine"}])

    assert await client.rpc.call("fake", "svc", "Get", timeout=5) == "mine"


async def test_retained_reply_does_not_end_the_call(driver: Client, client: Client) -> None:
    """
    A retained reply with the id of the call waiting now is a leftover in the broker, the live reply after
    it ends the call.
    """

    async def on_request(message: Message) -> None:
        call_id = json.loads(message.payload)["id"]
        reply_topic = f"{message.topic}/reply"
        await driver.raw.publish(reply_topic, json.dumps({"result": "kept", "id": call_id}), retain=True)
        await driver.raw.publish(reply_topic, "", retain=True)
        await driver.raw.publish(reply_topic, json.dumps({"result": "live", "id": call_id}))

    await driver.raw.subscribe("/rpc/v1/fake/svc/Get/+", on_request)

    assert await client.rpc.call("fake", "svc", "Get", timeout=5) == "live"


async def test_late_reply_after_timeout_does_not_reach_the_next_call(driver: Client, client: Client) -> None:
    """
    The reply to a call that timed out comes while the next call waits, and that call gets its own reply.
    """
    first_reply_due = asyncio.Event()

    async def answer(params: Any) -> Any:
        if params["n"] == 1:
            await first_reply_due.wait()
        return params["n"]

    await driver.rpc.add_method("svc", "Answer", answer)
    with pytest.raises(TimeoutError, match="no reply from /rpc/v1/driver/svc/Answer"):
        await client.rpc.call("driver", "svc", "Answer", {"n": 1}, timeout=0.2)

    second = asyncio.ensure_future(client.rpc.call("driver", "svc", "Answer", {"n": 2}, timeout=5))
    first_reply_due.set()
    assert await wait_or_dump(second, timeout=5) == 2
    assert get_internals(client)["rpc calls"] == 0


async def test_lost_link_fails_the_call_in_flight_and_calls_work_after_reconnect(
    driver: Client, dead_link: tuple[DeadLinkProxy, Client]
) -> None:
    """
    The reply to a call in flight is lost with the link, and the call fails at once. Without a link a call
    fails at once too. After reconnect the reply subscription is back.
    """
    proxy, client = dead_link
    started = asyncio.Event()
    release = asyncio.Event()

    async def hold(params: Any) -> Any:
        started.set()
        await release.wait()
        return params

    await driver.rpc.add_method("svc", "Hold", hold)
    await driver.rpc.add_method("svc", "Echo", echo)
    call = asyncio.ensure_future(client.rpc.call("driver", "svc", "Hold", {"n": 1}, timeout=60))
    await wait_or_dump(started.wait(), timeout=5)

    await proxy.drop(client)
    with pytest.raises(BrokerDisconnectedError):
        await wait_or_dump(call, timeout=1)
    with pytest.raises(BrokerDisconnectedError):
        await wait_or_dump(client.rpc.call("driver", "svc", "Echo", {}, timeout=60), timeout=1)

    await proxy.restore(client)
    release.set()
    assert await client.rpc.call("driver", "svc", "Echo", {"n": 2}, timeout=5) == {"n": 2}


async def test_close_ends_a_waiting_call_and_wait_method(connect: ConnectClient) -> None:
    """
    A call that waits for its reply and a wait for a method that never comes end with ClientClosedError
    when the client closes.
    """
    client = await connect("caller")
    call = asyncio.ensure_future(client.rpc.call("nobody", "svc", "Get", timeout=60))
    wait = asyncio.ensure_future(client.rpc.wait_method("nobody", "svc", "Get", timeout=None))
    await wait_until(
        lambda: get_internals(client)["rpc calls"] == get_internals(client)["rpc method waits"] == 1
    )

    await wait_or_dump(client.close(), timeout=5)

    for waiting in (call, wait):
        with pytest.raises(ClientClosedError):
            await wait_or_dump(waiting, timeout=1)


@pytest.mark.parametrize(
    "params, timeout, error",
    [
        ("text", 5, TypeError),
        ((1, 2), 5, TypeError),
        ({"x": object()}, 5, TypeError),
        ({"x": float("nan")}, 5, ValueError),
        ({}, None, TypeError),
        ({}, "5", TypeError),
        ({}, True, TypeError),
        ({}, float("inf"), ValueError),
        ({}, 10**400, ValueError),
    ],
    ids=[
        "params text",
        "params tuple",
        "params object",
        "params nan",
        "timeout none",
        "timeout text",
        "timeout bool",
        "timeout inf",
        "timeout int too large for float",
    ],
)
async def test_call_checks_params_and_timeout_before_sending(
    broker: MosquittoBroker, client: Client, params: Any, timeout: Any, error: type
) -> None:
    """
    params that is not a dict or a list or that strict JSON cannot carry, and a timeout that is not a finite
    number, are refused before anything goes to the broker.
    """
    with pytest.raises(error):
        await client.rpc.call("driver", "svc", "Get", params, timeout=timeout)
    assert not [item for item, _ in broker.get_subscriptions() if item.startswith("/rpc/")]


async def test_names_are_checked(client: Client) -> None:
    """
    Driver, service and method are levels of the topic, they follow the rules of device names. A name that
    makes the topic longer than the broker takes is invalid too.
    """
    for name in [*INVALID_NAMES, "m" * 70000]:
        for position in range(3):
            names = ["driver", "svc", "Get"]
            names[position] = name
            with pytest.raises(InvalidNameError):
                await client.rpc.call(*names, timeout=1)
            with pytest.raises(InvalidNameError):
                await client.rpc.wait_method(*names, timeout=1)
            if position:
                with pytest.raises(InvalidNameError):
                    await client.rpc.add_method(names[1], names[2], echo)
                with pytest.raises(InvalidNameError):
                    await client.rpc.remove_method(names[1], names[2])
    assert get_internals(client)["subscriptions"] == 0


# ------------------------------------------------------------
# Waiting for a server
# ------------------------------------------------------------


async def test_wait_method_returns_when_the_method_appears(driver: Client, client: Client) -> None:
    """
    The wait ends when the server announces the method, and at once when the announcement is there.
    An erased announcement does not end it.
    """
    wait = asyncio.ensure_future(client.rpc.wait_method("driver", "svc", "Echo", timeout=None))
    await wait_until(lambda: get_internals(client)["subscriptions"] == 1)
    await driver.raw.publish(ECHO, "", retain=True)
    await asyncio.sleep(0.1)
    assert not wait.done()

    await driver.rpc.add_method("svc", "Echo", echo)
    await wait_or_dump(wait, timeout=5)
    await wait_or_dump(client.rpc.wait_method("driver", "svc", "Echo", timeout=1), timeout=5)
    assert get_internals(client)["rpc method waits"] == 0
    assert get_internals(client)["subscriptions"] == 0


async def test_wait_method_times_out_and_outlives_a_lost_link(
    driver: Client, dead_link: tuple[DeadLinkProxy, Client]
) -> None:
    """
    A wait with a timeout raises TimeoutError. A wait without one goes on through a lost link and ends
    with the announcement after reconnect. A wait that starts without a link raises at once.
    """
    proxy, client = dead_link
    with pytest.raises(TimeoutError, match="did not appear"):
        await client.rpc.wait_method("driver", "svc", "Echo", timeout=0.1)

    wait = asyncio.ensure_future(client.rpc.wait_method("driver", "svc", "Echo", timeout=None))
    await wait_until(lambda: get_internals(client)["rpc method waits"] == 1)
    await proxy.drop(client)
    with pytest.raises(BrokerDisconnectedError):
        await wait_or_dump(client.rpc.wait_method("driver", "svc", "Other", timeout=None), timeout=2)
    await driver.rpc.add_method("svc", "Echo", echo)
    await proxy.restore(client)

    await wait_or_dump(wait, timeout=5)


# ------------------------------------------------------------
# Methods
# ------------------------------------------------------------


async def test_method_errors_reach_the_caller(driver: Client, client: Client) -> None:
    """
    An RpcError the handler raises goes with its code and data, without an integer code as -32000, data that
    is not JSON goes as text. An RpcError of a nested call goes as -32000 with its text in data, a handler
    that raises its own RpcError with the code of the nested call forwards that code. Another exception goes
    as -32000 with its text in data, a CancelledError of something the handler awaited too.
    """

    async def refuse(params: Any) -> Any:
        raise RpcError(1003, "Bus is busy", {"bus": params["bus"]})

    async def fail(_params: Any) -> Any:
        raise ValueError("no such port")

    async def fail_on_cancelled(_params: Any) -> Any:
        task = asyncio.ensure_future(asyncio.sleep(10))
        task.cancel()
        await task

    async def refuse_without_code(_params: Any) -> Any:
        raise RpcError(None, "No code")

    async def refuse_with_odd_data(_params: Any) -> Any:
        raise RpcError(1, "Odd data", float("nan"))

    async def nested(_params: Any) -> Any:
        return await driver.rpc.call("driver", "svc", "Missing", timeout=5)

    async def forward(params: Any) -> Any:
        try:
            return await nested(params)
        except RpcError as error:
            raise RpcError(error.code, error.message, error.data) from error

    # Method name, its handler and the (code, message, data) of the error the caller gets
    cases = [
        ("Refuse", refuse, (1003, "Bus is busy", {"bus": 2})),
        ("Fail", fail, (-32000, "Server error", "no such port")),
        ("Cancelled", fail_on_cancelled, (-32000, "Server error", "CancelledError")),
        ("NoCode", refuse_without_code, (-32000, "No code", None)),
        ("OddData", refuse_with_odd_data, (1, "Odd data", "nan")),
        ("Nested", nested, (-32000, "Server error", "Method not found [-32601]")),
        ("Forward", forward, (-32601, "Method not found", None)),
    ]
    for name, handler, _ in cases:
        await driver.rpc.add_method("svc", name, handler)

    for name, _, expected in cases:
        with pytest.raises(RpcError) as raised:
            await client.rpc.call("driver", "svc", name, {"bus": 2}, timeout=5)
        assert (raised.value.code, raised.value.message, raised.value.data) == expected, name
    # A request task ends when the broker confirmed its reply, a moment after the caller got it
    await wait_until(lambda: get_internals(driver)["rpc requests"] == 0)


@pytest.mark.parametrize("result", [False, 0, "", [], {}])
async def test_method_may_return_any_json_value_but_none(driver: Client, client: Client, result: Any) -> None:
    """
    Falsy values go as they are. None is refused with -32000, the client of python3-mqttrpc takes no
    null result. A result JSON cannot carry gets -32000 too, the request still gets an answer.
    """

    def give(params: Any) -> Any:
        return {"good": result, "none": None, "nan": float("nan")}[params["give"]]

    await driver.rpc.add_method("svc", "Give", give)

    assert await client.rpc.call("driver", "svc", "Give", {"give": "good"}, timeout=5) == result
    for given, text in [("none", "handler returned None"), ("nan", "not a JSON value")]:
        with pytest.raises(RpcError, match=text):
            await client.rpc.call("driver", "svc", "Give", {"give": given}, timeout=5)


async def test_unknown_method_gets_method_not_found(driver: Client, client: Client) -> None:
    """
    The server listens to the whole driver. A method it does not serve gets -32601 at once.
    """
    await driver.rpc.add_method("svc", "Echo", echo)

    with pytest.raises(RpcError) as raised:
        await wait_or_dump(client.rpc.call("driver", "svc", "Missing", timeout=30), timeout=5)
    assert raised.value.code == RpcErrorCode.METHOD_NOT_FOUND


@pytest.mark.parametrize(
    "payload, expected",
    [
        ("{broken", {"error": {"code": -32700, "message": "Parse error"}, "id": None}),
        (
            '{"id": 1, "params": {"x": NaN}}',
            {"error": {"code": -32700, "message": "Parse error"}, "id": None},
        ),
        ("[1, 2]", {"error": {"code": -32600, "message": "Invalid request"}, "id": None}),
        ('{"id": 7, "params": "x"}', {"error": {"code": -32602, "message": "Invalid params"}, "id": 7}),
        ('{"id": "s", "params": [5], "jsonrpc": "2.0"}', {"result": [5], "error": None, "id": "s"}),
        ('{"id": null}', {"result": {}, "error": None, "id": None}),
        ('{"id": 1.5, "params": null}', {"result": {}, "error": None, "id": 1.5}),
        (
            '{"id": 1, "params": {"x": 1e400}}',
            {"error": {"code": -32700, "message": "Parse error"}, "id": None},
        ),
        ("[" * 20000, {"error": {"code": -32700, "message": "Parse error"}, "id": None}),
    ],
    ids=[
        "broken json",
        "nan",
        "not an object",
        "params text",
        "extra field",
        "id null",
        "id fraction",
        "number too large",
        "nesting too deep",
    ],
)
async def test_server_answers_malformed_requests(
    connect: ConnectClient, driver: Client, payload: str, expected: dict
) -> None:
    """
    Broken JSON, NaN, a number too large for a float and nesting too deep for the parser get -32700. A request
    that is not an object gets -32600, params that are not a dict or a list -32602. An extra field is ignored,
    the id comes back as it was.
    """
    await driver.rpc.add_method("svc", "Echo", echo)
    replies = await send_request(await connect("sender"), ECHO, payload)

    await wait_until(lambda: len(replies) == 1)
    assert json.loads(replies[0]) == expected


async def test_request_without_id_or_retained_gets_no_answer(connect: ConnectClient, driver: Client) -> None:
    """
    A request without an id is a notification. A retained request would run after every reconnect, the
    server ignores it.
    """
    calls = []
    await driver.rpc.add_method("svc", "Echo", lambda params: calls.append(params) or params)
    sender = await connect("sender")
    replies = await send_request(sender, ECHO, '{"params": {"n": 1}}')
    await sender.raw.publish(f"{ECHO}/raw-sender", '{"id": 2, "params": {}}', retain=True)
    await sender.raw.publish(f"{ECHO}/raw-sender", "", retain=True)
    await sender.raw.publish(f"{ECHO}/raw-sender", '{"id": 3, "params": {"n": 3}}')

    await wait_until(lambda: len(replies) == 1)
    assert json.loads(replies[0])["id"] == 3
    assert calls == [{"n": 1}, {"n": 3}]


async def test_requests_to_one_method_run_in_parallel(driver: Client, client: Client) -> None:
    """
    Each request runs in a task of its own, a request that waits does not hold the next one.
    """
    release = asyncio.Event()
    running = []

    async def hold(params: Any) -> Any:
        running.append(params["n"])
        await release.wait()
        return params["n"]

    await driver.rpc.add_method("svc", "Hold", hold)
    calls = asyncio.gather(*(client.rpc.call("driver", "svc", "Hold", {"n": n}, timeout=5) for n in range(3)))
    await wait_until(lambda: len(running) == 3)
    release.set()

    assert await wait_or_dump(calls, timeout=5) == [0, 1, 2]


async def test_add_method_rejects_a_wrong_handler_and_a_served_method(driver: Client) -> None:
    """
    A handler that does not take params fails at once, as does a second handler for the same method.
    """
    with pytest.raises(TypeError):
        await driver.rpc.add_method("svc", "Bad", lambda: None)
    await driver.rpc.add_method("svc", "Echo", echo)
    with pytest.raises(AlreadyCreatedError):
        await driver.rpc.add_method("svc", "Echo", echo)


async def test_announcement_lives_while_the_method_is_served(
    broker: MosquittoBroker, connect: ConnectClient
) -> None:
    """
    The announcement is in the broker after add_method and again after a broker restart. remove_method erases
    it, the other methods stay served, and the request subscription goes with the last method. close() erases
    the rest.
    """
    server = await connect("driver")
    caller = await connect("caller")
    await server.rpc.add_method("svc", "Echo", echo)
    await server.rpc.add_method("svc", "Other", echo)
    assert await read_retained(broker.port, "/rpc/v1/driver/#") == {
        ECHO: b"1",
        "/rpc/v1/driver/svc/Other": b"1",
    }

    await restart_broker(broker, server)
    await wait_retained(broker.port, "/rpc/v1/driver/#", {ECHO: b"1", "/rpc/v1/driver/svc/Other": b"1"})

    await server.rpc.remove_method("svc", "Other")
    assert await read_retained(broker.port, "/rpc/v1/driver/#") == {ECHO: b"1"}
    assert "/rpc/v1/driver/+/+/+" not in broker.get_unsubscriptions()
    assert await caller.rpc.call("driver", "svc", "Echo", {"n": 1}, timeout=5) == {"n": 1}
    await server.rpc.remove_method("svc", "Echo")
    assert "/rpc/v1/driver/+/+/+" in broker.get_unsubscriptions()

    await server.rpc.add_method("svc", "Echo", echo)
    await wait_or_dump(server.close(), timeout=5)
    assert await read_retained(broker.port, "/rpc/v1/driver/#") == {}


async def test_add_method_without_a_link_serves_after_reconnect(
    driver: Client, dead_link: tuple[DeadLinkProxy, Client]
) -> None:
    """
    Without a link add_method returns at once, the subscription and the announcement go out after reconnect.
    """
    proxy, server = dead_link
    await proxy.drop(server)
    await wait_or_dump(server.rpc.add_method("svc", "Echo", echo), timeout=1)
    await proxy.restore(server)

    await driver.rpc.wait_method("test-service", "svc", "Echo", timeout=5)
    assert await driver.rpc.call("test-service", "svc", "Echo", {"n": 1}, timeout=5) == {"n": 1}


async def test_close_cancels_requests_and_works_from_a_method(connect: ConnectClient, client: Client) -> None:
    """
    close() called from a method handler does not wait for that handler, and the handler goes on after it.
    Other requests are cancelled and their callers get no answer.
    """
    server = await connect("driver")
    stopped = asyncio.Event()
    closed = asyncio.Event()

    async def hold(_params: Any) -> Any:
        try:
            await asyncio.Event().wait()
        finally:
            stopped.set()

    async def shutdown(_params: Any) -> Any:
        await server.close()
        closed.set()
        return True

    await server.rpc.add_method("svc", "Hold", hold)
    await server.rpc.add_method("svc", "Shutdown", shutdown)
    held = asyncio.ensure_future(client.rpc.call("driver", "svc", "Hold", timeout=1))
    await wait_until(lambda: get_internals(server)["rpc requests"] == 1)

    with pytest.raises(TimeoutError):
        await client.rpc.call("driver", "svc", "Shutdown", timeout=1)
    await wait_or_dump(asyncio.gather(stopped.wait(), closed.wait()), timeout=5)
    with pytest.raises(TimeoutError):
        await held


async def test_method_removed_in_cleanup_during_close_leaves_no_announcement(
    broker: MosquittoBroker, connect: ConnectClient
) -> None:
    """
    A background task removes its method in finally, which runs while close() cancels the task. close() still
    erases the announcement.
    """
    server = await connect("driver")
    served = asyncio.Event()

    async def serve() -> None:
        await server.rpc.add_method("svc", "Echo", echo)
        served.set()
        try:
            await asyncio.Event().wait()
        finally:
            await server.rpc.remove_method("svc", "Echo")

    server.start_task(serve())
    await wait_or_dump(served.wait(), timeout=5)
    await wait_or_dump(server.close(), timeout=5)

    assert await read_retained(broker.port, "/rpc/v1/driver/#") == {}


@pytest.mark.parametrize("racing", ["add_method", "call"])
async def test_add_method_or_call_racing_close_raises_client_closed(
    broker: MosquittoBroker, connect: ConnectClient, monkeypatch: pytest.MonkeyPatch, racing: str
) -> None:
    """
    close() from another task begins while add_method or the first call waits for the end of retained
    delivery. The marker comes after close() erased the announcements and failed the calls. The racing call
    raises ClientClosedError and publishes nothing.
    """
    server = await connect("driver")
    rpc_messages = await watch_messages(connect, "/rpc/v1/#")
    if racing == "call":
        await server.rpc.add_method("svc", "Echo", echo)
    subscriber = server._subscriber  # pylint: disable=protected-access
    deliver_marker = subscriber._marker_arrived  # pylint: disable=protected-access
    held: list[str] = []
    monkeypatch.setattr(subscriber, "_marker_arrived", held.append)
    if racing == "add_method":
        racer = asyncio.ensure_future(server.rpc.add_method("svc", "Echo", echo))
    else:
        racer = asyncio.ensure_future(server.rpc.call("nobody", "svc", "Get", timeout=5))
    await wait_until(lambda: bool(held))

    closing = asyncio.ensure_future(server.close())
    # The marker comes once close() has erased the announcement
    await wait_until(lambda: ECHO in get_erased_topics(rpc_messages))
    for topic in held:
        deliver_marker(topic)

    with pytest.raises(ClientClosedError):
        await wait_or_dump(racer, timeout=3)
    await wait_or_dump(closing, timeout=5)
    assert await read_retained(broker.port, "/rpc/v1/driver/#") == {}
    assert not [message for message in rpc_messages if message.topic.startswith("/rpc/v1/nobody/")]


@pytest.mark.parametrize("first_caller", ["add_method", "call"])
async def test_cancelled_first_caller_keeps_the_shared_subscription(
    connect: ConnectClient, monkeypatch: pytest.MonkeyPatch, first_caller: str
) -> None:
    """
    Two methods or two calls subscribe at once to the request or the reply filter, which they share. The first
    is cancelled while the subscription waits for the broker. The second still gets its requests or its reply.
    """
    server = await connect("driver")
    caller = await connect("caller")
    subscribing = server if first_caller == "add_method" else caller
    if first_caller == "call":
        await server.rpc.add_method("svc", "Echo", echo)
    released = hold_end_markers(subscribing, monkeypatch)
    if first_caller == "add_method":
        first = asyncio.ensure_future(server.rpc.add_method("svc", "First", echo))
        second = asyncio.ensure_future(server.rpc.add_method("svc", "Echo", echo))
    else:
        first = asyncio.ensure_future(caller.rpc.call("driver", "svc", "Echo", {"n": 1}, timeout=5))
        second = asyncio.ensure_future(caller.rpc.call("driver", "svc", "Echo", {"n": 2}, timeout=5))
    marker_waits = subscribing._subscriber._marker_waits  # pylint: disable=protected-access
    await wait_until(lambda: len(marker_waits) == 2)
    first.cancel()
    await asyncio.gather(first, return_exceptions=True)
    released.set()

    if first_caller == "add_method":
        await wait_or_dump(second, timeout=5)
        assert await caller.rpc.call("driver", "svc", "Echo", {"n": 2}, timeout=2) == {"n": 2}
    else:
        assert await wait_or_dump(second, timeout=5) == {"n": 2}


async def test_close_from_a_method_that_close_cancels_does_not_wait_for_itself(
    connect: ConnectClient, client: Client
) -> None:
    """
    A method handler closes the client in its finally, which runs when close() from outside cancels it.
    Neither call waits for the other.
    """
    server = await connect("driver")
    holding = asyncio.Event()

    async def hold(_params: Any) -> Any:
        holding.set()
        try:
            await asyncio.Event().wait()
        finally:
            await server.close()

    await server.rpc.add_method("svc", "Hold", hold)
    held = asyncio.ensure_future(client.rpc.call("driver", "svc", "Hold", timeout=60))
    await wait_or_dump(holding.wait(), timeout=5)

    await wait_or_dump(server.close(), timeout=5)

    assert not server.is_connected
    held.cancel()
    await asyncio.gather(held, return_exceptions=True)


@pytest.mark.parametrize("held", ["SUBACK", "PUBACK of the announcement"])
async def test_add_method_cancelled_while_it_waits_for_the_broker(
    driver: Client, dead_link: tuple[DeadLinkProxy, Client], held: str
) -> None:
    """
    add_method is cancelled while the broker holds its answer. Before the subscription is in the broker the
    method is not served, and add_method can run again. Once the announcement is out the method stays.
    """
    proxy, server = dead_link
    if held == "PUBACK of the announcement":
        await server.rpc.add_method("svc", "First", echo)
    proxy.broker_delay = 1.0
    adding = asyncio.ensure_future(server.rpc.add_method("svc", "Echo", echo))
    await asyncio.sleep(0.3)
    adding.cancel()
    await asyncio.gather(adding, return_exceptions=True)
    proxy.broker_delay = 0.0

    if held == "SUBACK":
        await wait_or_dump(server.rpc.add_method("svc", "Echo", echo), timeout=5)
    else:
        with pytest.raises(AlreadyCreatedError):
            await server.rpc.add_method("svc", "Echo", echo)
    await driver.rpc.wait_method("test-service", "svc", "Echo", timeout=5)
    assert await driver.rpc.call("test-service", "svc", "Echo", {"n": 1}, timeout=5) == {"n": 1}


async def test_remove_method_skips_what_is_not_served_and_after_close(
    broker: MosquittoBroker, connect: ConnectClient
) -> None:
    """
    remove_method of a method that was never added returns. After close() it returns too, and close() has
    erased the announcement.
    """
    server = await connect("driver")
    await server.rpc.remove_method("svc", "Never")
    await server.rpc.add_method("svc", "Echo", echo)

    await wait_or_dump(server.close(), timeout=5)

    await wait_or_dump(server.rpc.remove_method("svc", "Echo"), timeout=2)
    assert await read_retained(broker.port, "/rpc/v1/driver/#") == {}


async def test_request_after_close_began_does_not_run(
    connect: ConnectClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    close() has cancelled the requests, but the session still reads messages. A request that comes now does
    not start its handler.
    """
    server = await connect("driver")
    calls = []

    async def work(params: Any) -> Any:
        calls.append(params)
        return params

    await server.rpc.add_method("svc", "Work", work)
    entered, release = asyncio.Event(), asyncio.Event()
    device_close = server._device_manager.close  # pylint: disable=protected-access

    async def held_close() -> None:
        entered.set()
        await release.wait()
        await device_close()

    monkeypatch.setattr(server._device_manager, "close", held_close)  # pylint: disable=protected-access
    closing = asyncio.ensure_future(server.close())
    await wait_or_dump(entered.wait(), timeout=5)
    sender = await connect("sender")
    replies = await send_request(sender, "/rpc/v1/driver/svc/Work", '{"id": 1, "params": {"n": 1}}')
    await asyncio.sleep(0.5)

    assert (calls, replies, get_internals(server)["rpc requests"]) == ([], [], 0)
    release.set()
    await wait_or_dump(closing, timeout=5)
