"""
Background tasks the library keeps a reference to.
"""

import asyncio
import logging
from typing import Any, Coroutine, Iterable, Optional

from wb_mqtt_lib._logs import log_failure


def is_cancelled_from_outside() -> bool:
    """
    Whether the current task was cancelled, not just handed a CancelledError by something it awaited.
    """
    task = asyncio.current_task()
    return task is not None and task.cancelling() > 0


def retrieve_error(future: asyncio.Future) -> None:
    """
    Mark the error of a future as read, for a future nobody may wait for any more.
    """
    if not future.cancelled():
        future.exception()


def fail_futures(futures: Iterable[asyncio.Future], error: Exception) -> None:
    """
    End the waits that are not done yet with the error.
    """
    for future in futures:
        if not future.done():
            future.set_exception(error)


class TaskSet:
    """
    Tasks that run in the background until they end or the owner cancels them.

    The set keeps a reference to every task, otherwise Python may collect a task in the middle of its work,
    and logs the error of a task that failed.
    """

    def __init__(self, logger: logging.Logger) -> None:
        self._logger = logger
        self._tasks: set[asyncio.Task] = set()

    def __len__(self) -> int:
        return len(self._tasks)

    def __contains__(self, task: object) -> bool:
        return task in self._tasks

    def get_tasks(self) -> list[asyncio.Task]:
        """
        The running tasks.
        """
        return list(self._tasks)

    def start_task(
        self, coroutine: Coroutine[Any, Any, Any], name: str, log_error: bool = True
    ) -> asyncio.Task:
        """
        Start a task and keep a reference to it.

        Args:
            log_error: log the error of the task. False for a task whose caller gets the error itself.
        """
        task = asyncio.create_task(coroutine, name=name)
        self._tasks.add(task)
        task.add_done_callback(self._forget_and_log_failure if log_error else self._forget_silently)
        return task

    async def cancel_all_tasks(
        self, extra_tasks: Iterable[asyncio.Task] = (), spare: Optional[asyncio.Task] = None
    ) -> None:
        """
        Cancel every task and extra_tasks and wait until they end.

        The task that calls this and spare are skipped, so close() works from a background task of the client.
        """
        current_task = asyncio.current_task()
        tasks = [
            task for task in (*self._tasks, *extra_tasks) if task is not current_task and task is not spare
        ]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    def _forget_silently(self, task: asyncio.Task) -> None:
        self._tasks.discard(task)
        retrieve_error(task)

    def _forget_and_log_failure(self, task: asyncio.Task) -> None:
        self._tasks.discard(task)
        if task.cancelled():
            if not task.cancelling():
                # Nobody cancelled the task, it ended with a CancelledError of something it awaited.
                # result() raises that error with its traceback.
                try:
                    task.result()
                except asyncio.CancelledError as error:
                    log_failure(self._logger, f"Task {task.get_name()}", error)
        elif task.exception() is not None:
            log_failure(self._logger, f"Task {task.get_name()}", task.exception())
