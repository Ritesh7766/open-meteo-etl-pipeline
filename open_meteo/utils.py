import asyncio

from collections.abc import Coroutine
from concurrent.futures import ThreadPoolExecutor
from typing import Any, TypeVar

T = TypeVar("T")


def run_sync(coro: Coroutine[Any, Any, T]) -> T:
    """Run a coroutine to completion from synchronous code.

    Uses ``asyncio.run`` when no event loop is running. Otherwise (e.g. a
    Databricks task, which runs inside an IPython kernel) runs it on a fresh
    loop in a worker thread, since a second loop cannot start on this thread.

    Parameters
    ----------
    coro : Coroutine[Any, Any, T]
        The coroutine to run.

    Returns
    -------
    result : T
        The coroutine's return value.
    """
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)
    with ThreadPoolExecutor(max_workers=1) as executor:
        return executor.submit(asyncio.run, coro).result()
