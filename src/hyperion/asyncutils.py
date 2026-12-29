import asyncio
import inspect
from collections.abc import AsyncIterable, AsyncIterator, Callable, Coroutine, Iterable
from types import TracebackType
from typing import TYPE_CHECKING, Any, TypeVar

from hyperion.log import get_logger

if TYPE_CHECKING:
    from typing import Self

T = TypeVar("T")


logger = get_logger("hyperion-asyncutils")


async def iter_async(iterable: Iterable[T]) -> AsyncIterator[T]:
    for item in iterable:
        yield item


async def aiter_any(
    iterable: Iterable[T] | AsyncIterable[T] | Callable[[], Iterable[T] | AsyncIterable[T]],
) -> AsyncIterator[T]:
    asyncgen: AsyncIterable[T]
    if inspect.isasyncgen(iterable) or isinstance(iterable, AsyncIterable):
        asyncgen = iterable
    elif inspect.isasyncgenfunction(iterable):
        asyncgen = iterable()
    elif inspect.isgenerator(iterable) or isinstance(iterable, Iterable):
        asyncgen = iter_async(iterable)
    elif inspect.isgeneratorfunction(iterable):
        asyncgen = iter_async(iterable())
    elif callable(iterable):
        result = iterable()
        if inspect.isasyncgen(result) or isinstance(result, AsyncIterable):
            asyncgen = result
        elif inspect.isgenerator(result) or isinstance(result, Iterable):
            asyncgen = iter_async(result)
        else:
            raise TypeError("Provided value cannot be iterated over.")
    else:
        raise TypeError("Provided value cannot be iterated over.")
    async for item in asyncgen:
        yield item


def get_loop() -> asyncio.AbstractEventLoop:
    """Get the current running loop or create a new one if not running."""
    try:
        return asyncio.get_running_loop()
    except RuntimeError:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        return loop


class TaskPool:
    """Run coroutines concurrently, at most ``limit`` at a time (0 means no limit).

    The first task to fail cancels the others and the ``async with`` body, and its exception is raised
    as is. If the body raises an ``Exception`` first, tasks already spawned finish before it propagates.
    Failures after the first are logged.
    """

    def __init__(self, limit: int = 0) -> None:
        if limit < 0:
            raise ValueError(f"limit must not be negative, got {limit}")
        self._limit = limit
        self._group: asyncio.TaskGroup | None = None

    async def __aenter__(self) -> "Self":
        if self._group is not None:
            raise RuntimeError(f"{type(self).__name__!r} is already in use.")
        self._slots = asyncio.Semaphore(self._limit) if self._limit else None
        self._tasks: set[asyncio.Task[None]] = set()
        self._idle = asyncio.Event()
        self._failure: BaseException | None = None
        self._group = await asyncio.TaskGroup().__aenter__()
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        if isinstance(exc, Exception):
            self._record_failure(exc)
        elif exc is not None and not isinstance(exc, asyncio.CancelledError):
            # KeyboardInterrupt and the like always propagate, so an earlier failure is only logged.
            earlier, self._failure = self._failure, exc
            if earlier is not None:
                self._record_failure(earlier)
        try:
            await self._join(exc)
        finally:
            self._group = None
        failure = self._failure
        if failure is None or failure is exc:
            return
        context = failure.__context__
        try:
            raise failure
        finally:
            # Raising here would otherwise replace the failure's own context with ``exc``.
            failure.__context__ = context

    async def spawn(self, coroutine: Coroutine[Any, Any, Any]) -> None:
        """Start ``coroutine``, first waiting for a free slot if the pool is full."""
        group = self._group
        if group is None:
            coroutine.close()
            raise RuntimeError(f"{type(self).__name__!r} must be used in an 'async with' context.")
        if self._slots is not None:
            # Acquired here, not in the task: a coroutine may never suspend, so this is the only
            # point where a failure or cancellation can stop further work.
            try:
                await self._slots.acquire()
            except BaseException:
                coroutine.close()
                raise
        runner = self._run(coroutine)
        try:
            task = group.create_task(runner)
        except BaseException:
            runner.close()
            self._release(coroutine)
            raise
        self._tasks.add(task)
        self._idle.clear()
        # Runs after the group's own callback, so a failure cancels a waiting body before the slot frees.
        task.add_done_callback(lambda task: self._finish(task, coroutine))

    async def _run(self, coroutine: Coroutine[Any, Any, Any]) -> None:
        try:
            await coroutine
        except asyncio.CancelledError as error:
            task = asyncio.current_task()
            if task is not None and task.cancelling():
                raise
            # TaskGroup ignores cancelled children, so this would go unnoticed.
            failure = RuntimeError("A pooled coroutine was cancelled from within.")
            self._record_failure(failure)
            raise failure from error
        except BaseException as error:
            self._record_failure(error)
            raise

    async def _join(self, exc: BaseException | None) -> None:
        assert self._group is not None  # noqa: S101 - narrows the type for mypy
        cause = exc
        if exc is None or isinstance(exc, Exception):
            cause = None
            # Python < 3.13 leaves the caller marked as cancelled if a task fails while the group itself waits.
            try:
                while self._tasks:
                    await self._idle.wait()
            except asyncio.CancelledError as error:
                cause = error
        try:
            await self._group.__aexit__(type(cause) if cause else None, cause, cause.__traceback__ if cause else None)
        except BaseExceptionGroup:
            pass  # Every member went through _record_failure.
        except asyncio.CancelledError:
            if isinstance(exc, Exception):
                logger.opt(exception=exc).error("Cancelled while finishing tasks after an error.")
            raise

    def _record_failure(self, error: BaseException) -> None:
        if self._failure is None:
            self._failure = error
        else:
            logger.opt(exception=error).error("Another failure occurred in the same task pool.")

    def _finish(self, task: asyncio.Task[None], coroutine: Coroutine[Any, Any, Any]) -> None:
        self._tasks.discard(task)
        if not self._tasks:
            self._idle.set()
        self._release(coroutine)

    def _release(self, coroutine: Coroutine[Any, Any, Any]) -> None:
        coroutine.close()  # No-op unless the task was cancelled before its first step.
        if self._slots is not None:
            self._slots.release()
