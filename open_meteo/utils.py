"""Helpers for the pipeline scripts: run async code and set up logging."""

import asyncio
import logging
from collections.abc import Coroutine
from concurrent.futures import ThreadPoolExecutor
from typing import Any

LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s: %(message)s"


def run_sync[T](coro: Coroutine[Any, Any, T]) -> T:
    """Run a coroutine to completion from synchronous code.

    Uses asyncio.run when no event loop is running. Otherwise (e.g. a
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


def setup_logging(level: int = logging.INFO) -> None:
    """Send open_meteo and script log records at level or above to stderr.

    Call once at the top of a pipeline script. Configures the ``open_meteo``
    and ``__main__`` loggers without modifying the root logger.

    Parameters
    ----------
    level : int, default=logging.INFO
        Minimum level to show, e.g. logging.DEBUG or logging.WARNING.

    Returns
    -------
    None
    """
    for name in ("open_meteo", "__main__"):
        logger = logging.getLogger(name)
        if not logger.handlers:
            handler = logging.StreamHandler()
            handler.setFormatter(logging.Formatter(LOG_FORMAT))
            logger.addHandler(handler)
            logger.propagate = False
        logger.setLevel(level)
