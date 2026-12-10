"""Helpers for the pipeline scripts: run async code and set up logging."""

import asyncio
import logging
from collections.abc import Callable, Coroutine
from concurrent.futures import ThreadPoolExecutor
from functools import wraps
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


def with_logging[**P, R](
    level: int = logging.INFO,
) -> Callable[[Callable[P, R]], Callable[P, R]]:
    """Send open_meteo log records at level or above to stderr.

    Decorate a script's main function with it. Only loggers named open_meteo
    or open_meteo.* are configured; the root logger is left as it is.

    Parameters
    ----------
    level : int, default=logging.INFO
        Minimum level to show, e.g. logging.DEBUG or logging.WARNING.

    Returns
    -------
    decorator : Callable[[Callable[P, R]], Callable[P, R]]
        Decorator that sets up logging before calling the wrapped function.
    """

    def decorator(func: Callable[P, R]) -> Callable[P, R]:
        @wraps(func)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            logger = logging.getLogger("open_meteo")
            if len(logger.handlers) == 0:  # configure once per process
                handler = logging.StreamHandler()
                handler.setFormatter(logging.Formatter(LOG_FORMAT))
                logger.addHandler(handler)
                logger.propagate = False  # don't also print via the root logger
            logger.setLevel(level)
            return func(*args, **kwargs)

        return wrapper

    return decorator
