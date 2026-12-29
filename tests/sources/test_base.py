"""Smoke tests for `hyperion.sources.base.Source`.

The Source ABC is moved-but-unchanged by F9 — its import path may shift between
`hyperion.sources.base` and a (future) explicit location, and its constructor
still takes a `Catalog`. These tests assert the minimal subclass contract so
import churn during the refactor surfaces as a test failure rather than a
runtime crash in zephlib.
"""

import asyncio
import datetime
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable
from types import SimpleNamespace

import pytest

from hyperion.domain.assets import DataLakeAsset
from hyperion.sources.base import Source, SourceAsset, SourceParamsType


class DummySource(Source):
    source = "dummy"

    def run(
        self,
        start_date: object = None,
        end_date: object = None,
        params: SourceParamsType | None = None,
    ) -> Awaitable[Iterable[SourceAsset]] | AsyncIterator[SourceAsset]:
        raise NotImplementedError


class TestSource:
    def test_subclass_with_source_name_works(self) -> None:
        # Pass a sentinel for the catalog so we don't construct one.
        sentinel: object = object()
        instance = DummySource(sentinel)  # type: ignore[arg-type]
        assert instance.catalog is sentinel
        assert instance.source == "dummy"

    def test_subclass_without_source_name_raises(self) -> None:
        class MissingNameSource(Source):
            # Inherits source = NotImplemented from the base.
            def run(
                self,
                start_date: object = None,
                end_date: object = None,
                params: SourceParamsType | None = None,
            ) -> Awaitable[Iterable[SourceAsset]] | AsyncIterator[SourceAsset]:
                raise NotImplementedError

        with pytest.raises(NotImplementedError, match="source name"):
            MissingNameSource(object())  # type: ignore[arg-type]


def _asset(name: str) -> SourceAsset:
    return SourceAsset(DataLakeAsset(name, datetime.datetime(2025, 1, 1, tzinfo=datetime.UTC)), data=[])


class FakeCatalog:
    def __init__(self, failing: str | None = None) -> None:
        self.failing = failing
        self.stored: list[str] = []
        self.running = self.peak = 0

    async def store_asset_async(self, asset: DataLakeAsset, *_: object, **__: object) -> None:
        self.running += 1
        self.peak = max(self.peak, self.running)
        await asyncio.sleep(0.01)
        self.running -= 1
        if asset.name == self.failing:
            raise OSError("upload failed")
        self.stored.append(asset.name)


class _OnlyAnext(AsyncIterator[SourceAsset]):
    def __init__(self) -> None:
        self.left = [_asset("b"), _asset("a")]

    async def __anext__(self) -> SourceAsset:
        if not self.left:
            raise StopAsyncIteration
        return self.left.pop()


async def _generated() -> AsyncIterator[SourceAsset]:
    yield _asset("a")
    yield _asset("b")


async def _returned() -> Iterable[SourceAsset]:
    return [_asset("a"), _asset("b")]


class TestSourceRun:
    @pytest.fixture(autouse=True)
    def _max_concurrency(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr("hyperion.sources.base.storage_config", SimpleNamespace(max_concurrency=2))

    async def test_respects_max_concurrency(self) -> None:
        class Many(DummySource):
            async def run(self, *_: object, **__: object) -> AsyncIterator[SourceAsset]:
                for _number in range(6):
                    yield _asset("a")

        catalog = FakeCatalog()
        await Many._run(catalog)  # type: ignore[arg-type]
        assert len(catalog.stored) == 6
        assert catalog.peak == 2

    @pytest.mark.parametrize("make_result", [_generated, _returned, _OnlyAnext])
    async def test_stores_every_asset(
        self, make_result: Callable[[], Awaitable[Iterable[SourceAsset]] | AsyncIterator[SourceAsset]]
    ) -> None:
        class Example(DummySource):
            def run(self, *_: object, **__: object) -> Awaitable[Iterable[SourceAsset]] | AsyncIterator[SourceAsset]:
                return make_result()

        catalog = FakeCatalog()
        await Example._run(catalog)  # type: ignore[arg-type]
        assert sorted(catalog.stored) == ["a", "b"]

    async def test_failed_upload_stops_and_closes_the_source(self) -> None:
        closed_in: list[asyncio.Task[object] | None] = []

        class Endless(DummySource):
            async def run(self, *_: object, **__: object) -> AsyncIterator[SourceAsset]:
                try:
                    yield _asset("bad")
                    while True:
                        yield _asset("good")
                finally:
                    closed_in.append(asyncio.current_task())

        with pytest.raises(OSError, match="upload failed"):
            async with asyncio.timeout(5):
                await Endless._run(FakeCatalog(failing="bad"))  # type: ignore[arg-type]
        assert closed_in == [asyncio.current_task()]

    async def test_crashing_source_keeps_uploads_in_progress(self) -> None:
        class Crashing(DummySource):
            async def run(self, *_: object, **__: object) -> AsyncIterator[SourceAsset]:
                yield _asset("a")
                raise ValueError("source crashed")

        catalog = FakeCatalog()
        with pytest.raises(ValueError, match="source crashed"):
            await Crashing._run(catalog)  # type: ignore[arg-type]
        assert catalog.stored == ["a"]
