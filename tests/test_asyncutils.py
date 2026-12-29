import asyncio
from collections.abc import AsyncIterable, AsyncIterator, Iterator
from contextlib import suppress
from typing import Any

import loguru
import pytest

from hyperion.asyncutils import TaskPool, aiter_any


async def async_iterator() -> AsyncIterator[int]:
    for i in range(5):
        yield i


def sync_iterator() -> Iterator[int]:
    yield from range(5)


class AsyncList(AsyncIterable[int]):
    def __init__(self, items: list[int]) -> None:
        self.items = items
        self.index = 0

    def __aiter__(self) -> "AsyncList":
        self.index = 0
        return self

    async def __anext__(self) -> int:
        if self.index < len(self.items):
            value = self.items[self.index]
            self.index += 1
            return value
        raise StopAsyncIteration


async def collect_test(subject: Any) -> set[int]:
    collected: set[int] = set()
    async for i in aiter_any(subject):
        collected.add(i)
    return collected


async def test_aiter_asyncgen() -> None:
    assert await collect_test(async_iterator()) == {0, 1, 2, 3, 4}


async def test_aiter_asyncgenfunction() -> None:
    assert await collect_test(async_iterator) == {0, 1, 2, 3, 4}


async def test_aiter_syncgen() -> None:
    assert await collect_test(sync_iterator()) == {0, 1, 2, 3, 4}


async def test_aiter_syncgenfunction() -> None:
    assert await collect_test(sync_iterator) == {0, 1, 2, 3, 4}


async def test_aiter_iterable() -> None:
    assert await collect_test((0, 1, 2, 3, 4)) == {0, 1, 2, 3, 4}


async def test_aiter_asynciterable() -> None:
    assert await collect_test(AsyncList([0, 1, 2, 3, 4])) == {0, 1, 2, 3, 4}


async def test_aiter_unsupported() -> None:
    with pytest.raises(TypeError, match=r"Provided value cannot be iterated over."):
        await collect_test(None)


async def test_aiter_callable_sync() -> None:
    assert await collect_test(lambda: [0, 1, 2, 3, 4]) == {0, 1, 2, 3, 4}


async def test_aiter_callable_def_sync() -> None:
    def factory() -> list[int]:
        return [0, 1, 2, 3, 4]

    assert await collect_test(factory) == {0, 1, 2, 3, 4}


async def test_aiter_callable_async() -> None:
    def factory() -> AsyncList:
        return AsyncList([0, 1, 2, 3, 4])

    assert await collect_test(factory) == {0, 1, 2, 3, 4}


async def test_aiter_callable_returning_noniterable() -> None:
    with pytest.raises(TypeError, match=r"Provided value cannot be iterated over."):
        await collect_test(lambda: lambda: [1, 2, 3])


class _BoomError(Exception):
    pass


async def _fail(error: BaseException) -> None:
    raise error


async def _until_cancelled(cancelled: list[str], name: str = "task") -> None:
    try:
        await asyncio.Event().wait()
    except asyncio.CancelledError:
        cancelled.append(name)
        raise


def _cancel_requests() -> int:
    task = asyncio.current_task()
    assert task is not None
    return task.cancelling()


@pytest.mark.filterwarnings("error::RuntimeWarning", "error::pytest.PytestUnraisableExceptionWarning")
class TestTaskPool:
    async def test_slow_task_does_not_block_the_others(self) -> None:
        release = asyncio.Event()
        done: list[int] = []

        async def quick(number: int) -> None:
            await asyncio.sleep(0)
            done.append(number)

        async with asyncio.timeout(5), TaskPool(limit=2) as pool:
            await pool.spawn(release.wait())
            for number in range(10):
                await pool.spawn(quick(number))
            assert len(done) >= 8
            release.set()
        assert done == list(range(10))

    @pytest.mark.parametrize(("limit", "expected_peak"), [(1, 1), (3, 3), (0, 10)])
    async def test_limit(self, limit: int, expected_peak: int) -> None:
        running = peak = 0

        async def task() -> None:
            nonlocal running, peak
            running += 1
            peak = max(peak, running)
            for _ in range(3):
                await asyncio.sleep(0)
            running -= 1

        async with TaskPool(limit=limit) as pool:
            for _ in range(10):
                await pool.spawn(task())
        assert running == 0
        assert peak == expected_peak

    def test_negative_limit_is_rejected(self) -> None:
        with pytest.raises(ValueError, match="negative"):
            TaskPool(limit=-1)

    async def test_failure_interrupts_a_busy_body(self) -> None:
        cancelled: list[str] = []

        async def use_pool() -> None:
            async with asyncio.timeout(5), TaskPool() as pool:
                await pool.spawn(_until_cancelled(cancelled))
                await pool.spawn(_fail(_BoomError()))
                await asyncio.Event().wait()

        with pytest.raises(_BoomError):
            await use_pool()
        assert cancelled == ["task"]
        assert _cancel_requests() == 0

    async def test_failure_interrupts_waiting_for_a_slot(self) -> None:
        cancelled: list[str] = []
        fail = asyncio.Event()

        async def fail_later() -> None:
            await fail.wait()
            raise _BoomError

        async def use_pool() -> None:
            async with asyncio.timeout(5), TaskPool(limit=2) as pool:
                await pool.spawn(_until_cancelled(cancelled))
                await pool.spawn(fail_later())
                fail.set()
                await pool.spawn(_until_cancelled(cancelled, "never started"))

        with pytest.raises(_BoomError):
            await use_pool()
        assert cancelled == ["task"]

    @pytest.mark.parametrize("sibling", [True, False])
    async def test_failure_after_the_body_finished(self, sibling: bool) -> None:
        cancelled: list[str] = []

        async def fail_later() -> None:
            await asyncio.sleep(0.01)
            raise _BoomError

        async def use_pool() -> None:
            async with asyncio.timeout(5), TaskPool() as pool:
                if sibling:
                    await pool.spawn(_until_cancelled(cancelled))
                await pool.spawn(fail_later())

        with pytest.raises(_BoomError):
            await use_pool()
        assert cancelled == (["task"] if sibling else [])
        assert _cancel_requests() == 0

    async def test_failure_keeps_its_cause_and_context(self) -> None:
        async def fail() -> None:
            try:
                raise KeyError("context")
            except KeyError:
                raise _BoomError from ValueError("cause")

        async def use_pool() -> None:
            async with TaskPool() as pool:
                await pool.spawn(fail())
                await asyncio.Event().wait()

        with pytest.raises(_BoomError) as caught:
            await use_pool()
        assert isinstance(caught.value.__cause__, ValueError)
        assert isinstance(caught.value.__context__, KeyError)

    async def test_failure_stops_coroutines_that_never_suspend(self) -> None:
        started: list[int] = []

        async def task(number: int) -> None:
            started.append(number)
            if number == 2:
                raise _BoomError

        async def use_pool() -> None:
            async with TaskPool(limit=2) as pool:
                for number in range(50):
                    await pool.spawn(task(number))

        with pytest.raises(_BoomError):
            await use_pool()
        assert len(started) < 10

    async def test_body_error_lets_spawned_tasks_finish(self) -> None:
        done: list[int] = []

        async def task(number: int) -> None:
            await asyncio.sleep(0.01)
            done.append(number)

        async def use_pool() -> None:
            async with TaskPool() as pool:
                await pool.spawn(task(1))
                await pool.spawn(task(2))
                raise _BoomError

        with pytest.raises(_BoomError):
            await use_pool()
        assert done == [1, 2]

    async def test_body_error_wins_over_a_later_task_failure(self) -> None:
        cancelled: list[str] = []

        async def fail_later() -> None:
            await asyncio.sleep(0.01)
            raise ValueError

        async def use_pool() -> None:
            async with asyncio.timeout(5), TaskPool() as pool:
                await pool.spawn(_until_cancelled(cancelled))
                await pool.spawn(fail_later())
                raise _BoomError

        with pytest.raises(_BoomError):
            await use_pool()
        assert cancelled == ["task"]
        assert _cancel_requests() == 0

    async def test_task_failure_wins_over_the_body_reacting_to_it(self) -> None:

        async def use_pool() -> None:
            async with TaskPool() as pool:
                await pool.spawn(_fail(_BoomError()))
                try:
                    await asyncio.Event().wait()
                except asyncio.CancelledError:
                    raise ValueError from None

        with pytest.raises(_BoomError):
            await use_pool()

    async def test_spawning_after_swallowing_the_cancellation(self) -> None:
        cancelled: list[str] = []

        async def use_pool() -> None:
            async with TaskPool() as pool:
                await pool.spawn(_fail(_BoomError()))
                with suppress(asyncio.CancelledError):
                    await asyncio.Event().wait()
                await pool.spawn(_until_cancelled(cancelled))

        with pytest.raises(_BoomError):
            await use_pool()
        assert cancelled == []

    @pytest.mark.parametrize("where", ["body", "slot", "drain", "drain after error"])
    async def test_outside_cancellation_cancels_tasks(self, where: str) -> None:
        cancelled: list[str] = []

        async def use_pool() -> None:
            async with TaskPool(limit=1) as pool:
                await pool.spawn(_until_cancelled(cancelled))
                if where == "body":
                    await asyncio.Event().wait()
                elif where == "slot":
                    await pool.spawn(_until_cancelled(cancelled, "never started"))
                elif where == "drain after error":
                    raise _BoomError

        user = asyncio.create_task(use_pool())
        await asyncio.sleep(0.01)
        user.cancel()
        with pytest.raises(asyncio.CancelledError):
            await user
        assert cancelled == ["task"]

    async def test_task_cancelled_before_it_starts(self) -> None:
        async def use_pool() -> None:
            async with TaskPool() as pool:
                await pool.spawn(_until_cancelled([]))
                raise asyncio.CancelledError

        with pytest.raises(asyncio.CancelledError):
            await use_pool()

    async def test_coroutine_cancelled_from_within_is_a_failure(self) -> None:
        with pytest.raises(RuntimeError, match="cancelled from within"):
            async with TaskPool() as pool:
                await pool.spawn(_fail(asyncio.CancelledError()))

    @pytest.mark.parametrize("in_body", [True, False])
    async def test_base_exceptions_are_not_wrapped(self, in_body: bool) -> None:
        class Stop(BaseException):
            pass

        cancelled: list[str] = []

        async def use_pool() -> None:
            async with asyncio.timeout(5), TaskPool() as pool:
                await pool.spawn(_until_cancelled(cancelled))
                await asyncio.sleep(0)
                if in_body:
                    raise Stop
                await pool.spawn(_fail(Stop()))

        with pytest.raises(Stop):
            await use_pool()
        assert cancelled == ["task"]

    async def test_spawn_outside_the_context(self) -> None:
        pool = TaskPool()
        with pytest.raises(RuntimeError, match="async with"):
            await pool.spawn(asyncio.sleep(0))

    async def test_pool_closing_while_another_task_waits_for_a_slot(self) -> None:
        async with TaskPool(limit=1) as pool:
            await pool.spawn(asyncio.sleep(0.01))
            outsider = asyncio.create_task(pool.spawn(asyncio.sleep(0)))
            await asyncio.sleep(0)
        with pytest.raises(RuntimeError):
            await outsider

    async def test_interrupted_body_still_logs_the_task_failure(self) -> None:
        class Stop(BaseException):
            pass

        async def use_pool() -> None:
            async with TaskPool() as pool:
                await pool.spawn(_fail(_BoomError("lost upload")))
                try:
                    await asyncio.Event().wait()
                except asyncio.CancelledError:
                    raise Stop from None

        logged: list[str] = []
        sink = loguru.logger.add(logged.append, format="{message}")
        try:
            with pytest.raises(Stop):
                await use_pool()
        finally:
            loguru.logger.remove(sink)
        assert any("lost upload" in message for message in logged)

    async def test_pool_can_be_reused_after_a_failure(self) -> None:
        pool = TaskPool(limit=1)
        with pytest.raises(_BoomError):
            async with pool:
                await pool.spawn(_fail(_BoomError()))
        done = asyncio.Event()
        async with pool:
            await pool.spawn(asyncio.sleep(0))
            done.set()
        assert done.is_set()
