"""Tests for storage iterator helpers."""

import io

from sqlspec.storage.backends.base import AsyncObStoreStreamIterator, AsyncThreadedBytesIterator


class FakeAsyncStream:
    def __init__(self, chunks: "list[bytes | memoryview]") -> None:
        self._chunks = iter(chunks)

    def __aiter__(self) -> "FakeAsyncStream":
        return self

    async def __anext__(self) -> "bytes | memoryview":
        try:
            return next(self._chunks)
        except StopIteration as exc:
            raise StopAsyncIteration from exc


async def test_async_threaded_bytes_iterator_closes_file() -> None:
    """Ensure AsyncThreadedBytesIterator closes the wrapped file object via context manager."""
    file_obj = io.BytesIO(b"abcdef")

    async with AsyncThreadedBytesIterator(file_obj, chunk_size=2) as iterator:
        chunk = await iterator.__anext__()
        assert chunk == b"ab"
        assert not file_obj.closed

        # Exhaust the iterator
        async for _ in iterator:
            pass

    # Verified: Explicit cleanup or loop exit closes the file
    assert file_obj.closed


async def test_async_threaded_bytes_iterator_early_exit_closes_file() -> None:
    """Ensure AsyncThreadedBytesIterator closes the wrapped file object on early exit."""
    file_obj = io.BytesIO(b"abcdef")

    async with AsyncThreadedBytesIterator(file_obj, chunk_size=2) as iterator:
        async for chunk in iterator:
            assert chunk == b"ab"
            break

    # Verified: Context manager ensures closure even on break/early exit
    assert file_obj.closed


async def test_async_obstore_stream_iterator_delegates_to_stream() -> None:
    iterator = AsyncObStoreStreamIterator(FakeAsyncStream([b"abc"]), chunk_size=2)

    assert await iterator.__anext__() == b"abc"


async def test_async_obstore_stream_iterator_converts_buffer_chunks() -> None:
    """Verify AsyncObStoreStreamIterator converts non-bytes buffer chunks into owned bytes."""
    view = memoryview(bytearray(b"xyz"))
    iterator = AsyncObStoreStreamIterator(FakeAsyncStream([view]))
    chunk = await iterator.__anext__()

    assert type(chunk) is bytes
    assert chunk == b"xyz"


async def test_async_arrow_batch_iterator_cancel_serializes_aclose_and_consumes_exception() -> None:
    """Cancelled __anext__ keeps _in_flight for aclose() serialization and suppresses unretrieved-future errors."""
    import asyncio
    import gc
    import threading
    from typing import Any, cast

    from sqlspec.storage.backends.base import AsyncArrowBatchIterator

    events: list[str] = []
    started = threading.Event()
    release = threading.Event()

    class _BlockingIterator:
        def __iter__(self) -> "_BlockingIterator":
            return self

        def __next__(self) -> Any:
            events.append("next-start")
            started.set()
            release.wait(timeout=2.0)
            events.append("next-end")
            msg = "worker boom"
            raise RuntimeError(msg)

        def close(self) -> None:
            events.append("close")

    iterator = AsyncArrowBatchIterator(cast("Any", _BlockingIterator()))
    task = asyncio.create_task(iterator.__anext__())
    await asyncio.to_thread(started.wait, 2.0)
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
    assert iterator._in_flight is not None

    close_task = asyncio.create_task(iterator.aclose())
    await asyncio.sleep(0.02)
    assert "close" not in events
    release.set()
    await close_task
    assert events == ["next-start", "next-end", "close"]

    loop = asyncio.get_running_loop()
    loop_errors: list[dict[str, Any]] = []
    previous_handler = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, context: loop_errors.append(context))
    try:
        started_abandoned = threading.Event()
        release_abandoned = threading.Event()

        class _FailingIterator:
            def __iter__(self) -> "_FailingIterator":
                return self

            def __next__(self) -> Any:
                started_abandoned.set()
                release_abandoned.wait(timeout=2.0)
                msg = "abandoned boom"
                raise RuntimeError(msg)

        abandoned = AsyncArrowBatchIterator(cast("Any", _FailingIterator()))
        abandoned_task = asyncio.create_task(abandoned.__anext__())
        await asyncio.to_thread(started_abandoned.wait, 2.0)
        abandoned_task.cancel()
        try:
            await abandoned_task
        except asyncio.CancelledError:
            pass
        future = abandoned._in_flight
        assert future is not None
        finished = asyncio.Event()
        future.add_done_callback(lambda _fut: finished.set())
        release_abandoned.set()
        await asyncio.wait_for(finished.wait(), timeout=2.0)
        del abandoned, future
        gc.collect()
        await asyncio.sleep(0.01)
    finally:
        loop.set_exception_handler(previous_handler)
    assert loop_errors == []
