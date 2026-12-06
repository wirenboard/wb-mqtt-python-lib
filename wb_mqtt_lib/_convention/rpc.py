"""
client.rpc: MQTT-RPC of Wiren Board, calls to methods of other services and methods this service serves.

A request goes to /rpc/v1/<driver>/<service>/<method>/<client id> as {"id": ..., "params": ...}, the reply
comes to the same topic with /reply. A server announces a method with a retained "1" in
/rpc/v1/<driver>/<service>/<method>.
"""

import asyncio
import enum
import inspect
import itertools
import json
from typing import Any, Callable, Optional, Union

from wb_mqtt_lib._convention.values import check_name, parse_json_object
from wb_mqtt_lib._errors import (
    AlreadyCreatedError,
    BrokerDisconnectedError,
    ClientClosedError,
    InvalidNameError,
    RpcError,
)
from wb_mqtt_lib._listeners import BACKLOG_WARNING, check_handler_arguments
from wb_mqtt_lib._logs import get_logger, log_failure
from wb_mqtt_lib._mqtt import checks
from wb_mqtt_lib._mqtt.broker_connection import Message
from wb_mqtt_lib._mqtt.publisher import Publisher
from wb_mqtt_lib._mqtt.subscriber import Subscriber
from wb_mqtt_lib._tasks import (
    TaskSet,
    fail_futures,
    is_cancelled_from_outside,
    retrieve_error,
)

logger = get_logger(__name__)

RPC_ROOT = "/rpc/v1"
# What a server keeps retained in the topic of a method while it serves it
_ANNOUNCEMENT = "1"
# Longest part of a topic or a payload that goes to the log
_LOGGED_TEXT_LENGTH = 200
_NONE_RESULT_TEXT = "handler returned None, return a JSON value such as {} or true"

# params of a call
RpcParams = Union[dict, list, None]
# handler(params) of a method, a function or a coroutine function that returns a JSON value
RpcHandler = Callable[[Any], Any]


class RpcErrorCode(enum.IntEnum):
    """
    Error codes of MQTT-RPC servers. -32600 means one thing for C++ servers and another for the rest.
    """

    PARSE_ERROR = -32700
    # The request is not a valid request object, for Go and Python servers
    INVALID_REQUEST = -32600
    # The request timed out, for C++ servers on libwbmqtt1
    REQUEST_TIMEOUT = -32600
    METHOD_NOT_FOUND = -32601
    INVALID_PARAMS = -32602
    INTERNAL_ERROR = -32603
    # The request timed out, for C++ servers on libwbmqtt0
    LEGACY_REQUEST_TIMEOUT = -32100
    SERVER_ERROR = -32000


class _ServerRpcError(RpcError):
    """
    An error that another server answered a call with.
    """


class RpcManager:  # pylint: disable=too-many-instance-attributes
    """
    Calls and methods of MQTT-RPC behind client.rpc, and the hooks of the client for its sessions and close().

    The client builds it with its own subscriber and publisher. get_client_id gives the MQTT client id of
    the current connect(), is_closed tells whether close() of the client was called.
    """

    def __init__(  # pylint: disable=too-many-arguments
        self,
        driver: str,
        subscriber: Subscriber,
        publisher: Publisher,
        *,
        get_client_id: Callable[[], str],
        is_closed: Callable[[], bool],
    ) -> None:
        self._driver = driver
        self._subscriber = subscriber
        self._publisher = publisher
        self._get_client_id = get_client_id
        self._is_closed = is_closed

        # Calls that wait for their reply, by id. One counter for the life of the client, a late reply
        # never finds a newer call.
        self._call_ids = itertools.count(1)
        self._calls: dict[int, asyncio.Future] = {}
        # The reply filter has the client id, and connect() makes a new one
        self._reply_filter: Optional[str] = None
        self._method_waits: set[asyncio.Future] = set()

        # Methods this service serves
        self._handlers: dict[tuple[str, str], RpcHandler] = {}
        self._request_filter = f"{RPC_ROOT}/{driver}/+/+/+"
        self._request_tasks = TaskSet(logger)
        self._backlog_reported = False

    @property
    def call_count(self) -> int:
        return len(self._calls)

    @property
    def method_wait_count(self) -> int:
        return len(self._method_waits)

    @property
    def request_count(self) -> int:
        return len(self._request_tasks)

    # ------------------------------------------------------------
    # Client
    # ------------------------------------------------------------

    async def call(  # pylint: disable=too-many-arguments
        self, driver: str, service: str, method: str, params: RpcParams = None, *, timeout: float
    ) -> Any:
        self._raise_if_closed()
        topic = _get_method_topic(driver, service, method)
        _check_timeout(timeout)
        call_id = next(self._call_ids)
        payload = json.dumps({"id": call_id, "params": _get_request_params(params)}, allow_nan=False)
        reply = asyncio.get_running_loop().create_future()
        deadline = asyncio.timeout(timeout)
        try:
            async with deadline:
                await self._subscribe_replies()
                # close() began during the subscription and failed the calls it found before this one
                self._raise_if_closed()
                self._calls[call_id] = reply
                try:
                    await self._publisher.publish(f"{topic}/{self._get_client_id()}", payload)
                    return await reply
                finally:
                    del self._calls[call_id]
                    if reply.done():
                        retrieve_error(reply)
        except TimeoutError:
            if deadline.expired():
                raise TimeoutError(f"no reply from {topic} in {timeout:g} s") from None
            raise

    async def wait_method(self, driver: str, service: str, method: str, *, timeout: Optional[float]) -> None:
        self._raise_if_closed()
        topic = _get_method_topic(driver, service, method)
        if timeout is not None:
            _check_timeout(timeout)
        announced = asyncio.get_running_loop().create_future()

        def on_announcement(message: Message) -> None:
            # An empty message erases the announcement
            if message.payload and not announced.done():
                announced.set_result(None)

        if not self._subscriber.is_connected:
            raise BrokerDisconnectedError(f"the broker link is down, {topic} is not watched")
        self._method_waits.add(announced)
        deadline = asyncio.timeout(timeout)
        try:
            async with deadline:
                try:
                    await self._subscriber.subscribe([topic], on_announcement)
                except BrokerDisconnectedError:
                    # The subscriber keeps the filter, the announcement comes after reconnect
                    pass
                await announced
        except TimeoutError:
            if deadline.expired():
                raise TimeoutError(f"method {topic} did not appear in {timeout:g} s") from None
            raise
        finally:
            self._method_waits.discard(announced)
            if announced.done():
                retrieve_error(announced)
            await asyncio.shield(self._subscriber.unsubscribe(topic, on_announcement))

    def connection_lost(self) -> None:
        """
        Fail the calls that wait for a reply. The reply comes while the link is down and is lost.
        """
        fail_futures(
            self._calls.values(), BrokerDisconnectedError("the broker link dropped before the RPC reply")
        )

    async def _subscribe_replies(self) -> None:
        """
        Subscribe to the replies once per client id. A repeated call returns when the subscription is
        in the broker.

        Raises:
            BrokerDisconnectedError: no broker link.
            ClientClosedError: the client closes.
        """
        # Without a link the client id can be that of a connect() that failed
        if not self._subscriber.is_connected:
            raise BrokerDisconnectedError("the broker link is down, the RPC request is not sent")
        reply_filter = f"{RPC_ROOT}/+/+/+/{self._get_client_id()}/reply"
        previous_filter, self._reply_filter = self._reply_filter, reply_filter
        if previous_filter not in (None, reply_filter):
            await asyncio.shield(self._subscriber.unsubscribe(previous_filter, self._on_reply))
        await self._subscriber.subscribe([reply_filter], self._on_reply)

    def _on_reply(self, message: Message) -> None:
        """
        Hand a reply to its call. Runs in the read loop, outside the handler queues.
        """
        if message.retain:
            logger.debug("Retained RPC reply on %s ignored", message.topic)
            return
        body = parse_json_object(message.payload)
        call_id = body.get("id") if body is not None else None
        reply = self._calls.get(call_id) if checks.is_int(call_id) else None
        # A late reply after a timeout finds no call, as does a reply without an id
        if reply is None or reply.done():
            logger.debug(
                "RPC reply on %s finds no call: %r", message.topic, message.payload[:_LOGGED_TEXT_LENGTH]
            )
            return
        error = body.get("error")
        if error is None:
            reply.set_result(body.get("result"))
        else:
            reply.set_exception(_make_rpc_error(error))

    # ------------------------------------------------------------
    # Server
    # ------------------------------------------------------------

    async def add_method(self, service: str, method: str, handler: RpcHandler) -> RpcHandler:
        self._raise_if_closed()
        topic = _get_method_topic(self._driver, service, method)
        check_handler_arguments(handler, 1, "rpc")
        method_key = (service, method)
        if method_key in self._handlers:
            raise AlreadyCreatedError(f"RPC method {service}/{method} is served already")
        self._handlers[method_key] = handler
        try:
            await self._subscriber.subscribe([self._request_filter], self._on_request)
        except BrokerDisconnectedError:
            # The subscriber keeps the filter and subscribes after reconnect
            pass
        except BaseException:
            await self._forget_method(method_key, handler)
            raise
        if self._is_closed():
            # close() began during the subscription and does not know this method
            await self._forget_method(method_key, handler)
            raise ClientClosedError()
        try:
            # The announcement goes after the subscription. A client that sees it gets an answer.
            await self._publisher.publish(topic, _ANNOUNCEMENT, retain=True)
        except asyncio.CancelledError:
            # The publisher took the announcement before the first await and sends it. The method stays.
            raise
        except BaseException:
            await self._forget_method(method_key, handler)
            raise
        return handler

    async def remove_method(self, service: str, method: str) -> None:
        topic = _get_method_topic(self._driver, service, method)
        method_key = (service, method)
        if method_key not in self._handlers or self._is_closed():
            return
        del self._handlers[method_key]
        # The erasure goes first, a call after it gets -32601
        await self._publisher.publish(topic, "", retain=True)
        await self._unsubscribe_requests()

    def is_request_task(self, task: Optional[asyncio.Task]) -> bool:
        """
        Whether the task handles a request to a method of this client.
        """
        return task in self._request_tasks

    async def close(self, spare: Optional[asyncio.Task]) -> None:
        """
        End the waits with ClientClosedError, cancel the requests, except spare, and erase the announcements.
        """
        fail_futures(self._calls.values(), ClientClosedError())
        fail_futures(self._method_waits, ClientClosedError())
        await self._request_tasks.cancel_all_tasks(spare=spare)
        topics = [_get_method_topic(self._driver, service, method) for service, method in self._handlers]
        results = await asyncio.gather(
            *(self._publisher.publish(topic, "", retain=True) for topic in topics), return_exceptions=True
        )
        for topic, result in zip(topics, results):
            if isinstance(result, BaseException):
                logger.debug("RPC announcement %s is not erased: %s", topic, result)

    def _on_request(self, message: Message) -> None:
        """
        Start a task for a request. Runs in the read loop.
        """
        # A retained request comes again after each reconnect
        if message.retain:
            logger.debug("Retained RPC request on %s ignored", message.topic)
            return
        if self._is_closed():
            return
        task = self._request_tasks.start_task(
            self._serve_request(message), f"rpc request {message.topic[:_LOGGED_TEXT_LENGTH]}"
        )
        task.add_done_callback(self._rearm_backlog_warning)
        if len(self._request_tasks) >= BACKLOG_WARNING and not self._backlog_reported:
            self._backlog_reported = True
            logger.warning(
                "RPC methods of %s have %d requests running", self._driver, len(self._request_tasks)
            )

    async def _serve_request(self, message: Message) -> None:
        # The filter of the requests gives ["", "rpc", "v1", driver, service, method, client id]
        _, _, _, _, service, method, _ = message.topic.split("/")
        reply = await self._answer_request(service, method, message.payload)
        if reply is None:
            return
        reply_topic = f"{message.topic}/reply"
        try:
            await self._publisher.publish(reply_topic, reply)
        # ValueError means the client id of the request makes the reply topic too long
        except (BrokerDisconnectedError, ClientClosedError, ValueError) as error:
            logger.debug("RPC reply to %s is lost: %s", reply_topic[:_LOGGED_TEXT_LENGTH], error)

    async def _answer_request(self, service: str, method: str, payload: bytes) -> Optional[str]:
        """
        Run the method and make the reply. A request without an id is a JSON-RPC notification. It runs and
        gets no reply.
        """
        try:
            request = json.loads(payload, parse_constant=_reject_constant, parse_float=_parse_finite_float)
        except (ValueError, RecursionError):
            return _make_error_reply(None, RpcErrorCode.PARSE_ERROR, "Parse error")
        if not isinstance(request, dict):
            return _make_error_reply(None, RpcErrorCode.INVALID_REQUEST, "Invalid request")
        reply = await self._run_method(service, method, request.get("id"), request.get("params"))
        return reply if "id" in request else None

    async def _run_method(self, service: str, method: str, request_id: Any, params: Any) -> str:
        if params is None:
            params = {}
        elif not isinstance(params, (dict, list)):
            return _make_error_reply(request_id, RpcErrorCode.INVALID_PARAMS, "Invalid params")
        handler = self._handlers.get((service, method))
        if handler is None:
            return _make_error_reply(request_id, RpcErrorCode.METHOD_NOT_FOUND, "Method not found")
        return await _call_handler(handler, f"RPC method {service}/{method}", request_id, params)

    def _rearm_backlog_warning(self, _task: asyncio.Task) -> None:
        # TaskSet removes the task in its own callback, which runs first.
        # No tasks left means all requests ended.
        if not self._request_tasks:
            self._backlog_reported = False

    async def _forget_method(self, method_key: tuple[str, str], handler: RpcHandler) -> None:
        if self._handlers.get(method_key) is handler:
            del self._handlers[method_key]
            await self._unsubscribe_requests()

    async def _unsubscribe_requests(self) -> None:
        # add_method can add a method while unsubscribe waits for its lock
        await asyncio.shield(
            self._subscriber.unsubscribe(
                self._request_filter, self._on_request, is_still_needed=lambda: bool(self._handlers)
            )
        )

    # ------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------

    def _raise_if_closed(self) -> None:
        if self._is_closed():
            raise ClientClosedError()


class Rpc:
    """
    client.rpc: calls to methods of other services and methods this service serves.

    The client builds it over its RpcManager.
    """

    def __init__(self, manager: RpcManager) -> None:
        self._manager = manager

    async def call(  # pylint: disable=too-many-arguments
        self, driver: str, service: str, method: str, params: RpcParams = None, *, timeout: float
    ) -> Any:
        """
        Call a method of a server and return its result.

        Calls run in parallel. A handler or a method of this client can wait for a call.

        Args:
            params: a dict or a list, None sends {}.
            timeout: seconds for the whole call. C++ and Python servers do not answer an unknown method.

        Returns:
            The result, None too.

        Raises:
            InvalidNameError: a name is invalid or makes the topic longer than the broker takes.
            TypeError: params is not a dict, list or None, holds what JSON cannot carry, or timeout is
                not a number.
            ValueError: params holds NaN or infinity, or timeout is not finite.
            RpcError: the server answered with an error.
            TimeoutError: no reply in time.
            BrokerDisconnectedError: no broker link for the request, or it dropped before the reply.
            ClientClosedError: the client is closed or closes while waiting.
            Exception: an unexpected error of paho or aiomqtt while the call hands the request to paho,
                as it is.
        """
        return await self._manager.call(driver, service, method, params, timeout=timeout)

    async def wait_method(self, driver: str, service: str, method: str, *, timeout: Optional[float]) -> None:
        """
        Wait until a server announces the method. Returns at once when the announcement is there.

        A lost link does not end the wait, the announcement comes again after reconnect.

        Args:
            timeout: seconds to wait, None waits without a limit.

        Raises:
            InvalidNameError: a name is invalid or makes the topic longer than the broker takes.
            TypeError: timeout is not a number or None.
            ValueError: timeout is not finite.
            TimeoutError: the method did not appear in time.
            BrokerDisconnectedError: no broker link when the call starts.
            ClientClosedError: the client is closed or closes while waiting.
        """
        await self._manager.wait_method(driver, service, method, timeout=timeout)

    async def add_method(self, service: str, method: str, handler: RpcHandler) -> RpcHandler:
        """
        Serve /rpc/v1/<driver of the client>/<service>/<method>.

        Returns once the method answers requests and the broker confirmed the announcement. Without a link
        it returns at once. The client publishes the announcement again after each reconnect and erases it
        on close().

        handler(params) gets the params of a request as they came, a dict or a list, {} when the request
        has none. Requests run in parallel, to one method too. What the handler returns goes to the client,
        a JSON value and not None. An RpcError the handler raises goes to the client with its code. Another
        exception goes as -32000 "Server error" with its text in data, an RpcError of a nested call too.

        Returns:
            The handler.

        Raises:
            InvalidNameError: a name is invalid or makes the topic longer than the broker takes.
            TypeError: the handler does not take one argument.
            AlreadyCreatedError: the client serves the method now.
            ClientClosedError: the client is closed or closes while waiting. The method is not served.
            Exception: an unexpected error of paho or aiomqtt while the call hands the announcement to paho,
                as it is. The method is not served.
        """
        return await self._manager.add_method(service, method, handler)

    async def remove_method(self, service: str, method: str) -> None:
        """
        Stop serving a method and erase its announcement. Requests the method handles now go on.

        A method that is not served is skipped. After close() began nothing changes, close() erases
        the announcement and no request reaches the handler.

        Raises:
            InvalidNameError: a name is invalid or makes the topic longer than the broker takes.
            ClientClosedError: the client closes while the erasure waits for the broker.
            Exception: an unexpected error of paho or aiomqtt while the call hands the erasure to paho,
                as it is.
        """
        await self._manager.remove_method(service, method)


async def _call_handler(handler: RpcHandler, description: str, request_id: Any, params: Any) -> str:
    """
    Call a method handler and make the reply from its result or its exception.
    """
    try:
        result = handler(params)
        if inspect.isawaitable(result):
            result = await result
    except Exception as error:  # pylint: disable=broad-exception-caught
        # An RpcError of a nested call is a failure of this method. Its code is about the nested method,
        # -32601 would tell the caller that this method is missing.
        if isinstance(error, RpcError) and not isinstance(error, _ServerRpcError):
            code = error.code if checks.is_int(error.code) else RpcErrorCode.SERVER_ERROR
            return _make_error_reply(request_id, code, str(error.message), error.data)
        log_failure(logger, description, error)
        return _make_server_error_reply(request_id, str(error) or type(error).__name__)
    except asyncio.CancelledError as error:
        # A CancelledError of a task the handler awaited is a failure of the handler, not a stop
        if is_cancelled_from_outside():
            raise
        log_failure(logger, description, error)
        return _make_server_error_reply(request_id, type(error).__name__)

    if result is None:
        logger.error("%s failed: %s", description, _NONE_RESULT_TEXT)
        return _make_server_error_reply(request_id, _NONE_RESULT_TEXT)
    try:
        return json.dumps({"result": result, "error": None, "id": request_id}, allow_nan=False)
    except (TypeError, ValueError) as error:
        logger.error("%s returned what JSON cannot carry: %s", description, error)
        return _make_server_error_reply(request_id, f"the result is not a JSON value: {error}")


def _get_method_topic(driver: str, service: str, method: str) -> str:
    """
    The topic of a method. A name that makes it longer than the broker takes is an invalid name.

    Raises:
        InvalidNameError: a name is invalid.
    """
    check_name(driver, "driver")
    check_name(service, "service")
    check_name(method, "method")
    topic = f"{RPC_ROOT}/{driver}/{service}/{method}"
    try:
        checks.check_topic(topic)
    except ValueError as error:
        raise InvalidNameError(f"RPC names make a topic the broker refuses: {error}") from error
    return topic


def _check_timeout(timeout: float) -> None:
    if not checks.is_number(timeout):
        raise TypeError(f"timeout must be a number of seconds, got {timeout!r}")
    if not checks.is_finite(timeout):
        raise ValueError(f"timeout must be finite, got {timeout!r}")


def _get_request_params(params: RpcParams) -> Union[dict, list]:
    # Go servers answer -32602 to a request without params
    if params is None:
        return {}
    if not isinstance(params, (dict, list)):
        raise TypeError(f"params must be a dict, a list or None, got {type(params).__name__}")
    return params


def _make_rpc_error(error: Any) -> RpcError:
    """
    The exception for the error member of a reply.
    """
    if not isinstance(error, dict):
        return _ServerRpcError(None, str(error))
    code = error.get("code")
    message = error.get("message")
    return _ServerRpcError(
        code if checks.is_int(code) else None,
        str(message or ""),
        error.get("data"),
    )


def _make_error_reply(request_id: Any, code: int, message: str, data: Any = None) -> str:
    error: dict[str, Any] = {"code": int(code), "message": message}
    if data is not None:
        error["data"] = data
    try:
        return json.dumps({"error": error, "id": request_id}, allow_nan=False)
    except (TypeError, ValueError):
        error["data"] = str(data)
        return json.dumps({"error": error, "id": request_id}, allow_nan=False)


def _make_server_error_reply(request_id: Any, data: str) -> str:
    return _make_error_reply(request_id, RpcErrorCode.SERVER_ERROR, "Server error", data)


def _reject_constant(constant: str) -> Any:
    """
    NaN and infinity are not JSON. Go and C++ servers answer them with a parse error.
    """
    raise ValueError(f"{constant} is not JSON")


def _parse_finite_float(text: str) -> float:
    """
    json turns a number too large for a float into infinity.
    """
    number = float(text)
    if not checks.is_finite(number):
        raise ValueError(f"{text} is not a finite number")
    return number
