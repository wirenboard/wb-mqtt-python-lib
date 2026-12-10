"""
Errors the library raises. Link errors of aiomqtt reach the service as BrokerDisconnectedError
and LoginRejectedError.
"""

from typing import Any, Optional


class MqttLibError(Exception):
    """
    Base class of the library errors.
    """


class BrokerDisconnectedError(MqttLibError):
    """
    No broker link for what cannot wait for it.

    That is an event, such as a command or a pushbutton press, and a read of what the broker keeps.
    A broker that does not confirm an event in 5 s or answer a read in 30 s counts as a lost link.
    """


class NotOwnError(MqttLibError):
    """
    An operation allowed only on devices this client created.
    """


class ReadonlyControlError(MqttLibError):
    """
    A command to a foreign readonly control. By the convention such a control has no /on.
    """


class ControlMissingError(MqttLibError):
    """
    The control is not published right now, for example while its driver restarts, or an action
    of the owner on an own device the service removed.
    """


class LoginRejectedError(MqttLibError):
    """
    The broker rejected the login at the first connection. Retrying will not help.
    """


class ClientClosedError(MqttLibError):
    """
    The client is closed. Fields still read, writing, waiting and new listeners do not work.
    """

    def __init__(self, message: str = "the client is closed") -> None:
        super().__init__(message)


class DeviceTakenError(MqttLibError, ValueError):
    """
    The name is taken by a device of another driver, a device without a driver or controls alone,
    the client does not publish over it.
    """


class AlreadyCreatedError(MqttLibError, ValueError):
    """
    The device or the control was created by this client already, or the RPC method is served already.
    """


class RpcError(MqttLibError):
    """
    An MQTT-RPC error. A call raises it when the server answers with an error. A method handler raises it
    to answer with its own code.

    Args:
        code: the error code, see RpcErrorCode. None when the reply carries no integer code.
        message: the error text.
        data: details, a string or another JSON value. None when the reply carries none.
    """

    def __init__(self, code: Optional[int], message: str, data: Any = None) -> None:
        details = "" if data is None else f": {data}"
        super().__init__(f"{message} [{code}]{details}")
        self.code = code
        self.message = message
        self.data = data


class InvalidNameError(MqttLibError, ValueError):
    """
    A device, control or driver name, a control address, or an RPC service or method name, that would break
    the topics or the connection.
    """
