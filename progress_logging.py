"""A decorator that logs when a step starts, ends and how long it takes, or why it failed."""

import logging
import time
from collections.abc import Callable
from functools import wraps

logger = logging.getLogger("etl")


def log[**P, R](func: Callable[P, R]) -> Callable[P, R]:
    @wraps(func)
    def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
        logger.info("%s started", func.__name__)
        start = time.perf_counter()
        try:
            result = func(*args, **kwargs)
        except Exception:
            logger.exception("%s failed", func.__name__)
            raise
        logger.info("%s finished in %.2f s", func.__name__, time.perf_counter() - start)
        return result

    return wrapper
