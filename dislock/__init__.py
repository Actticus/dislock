"""Public package interface for dislock."""

import logging

from .core import (
    LeaseLock,
    LockContext,
    ScheduleLock,
    acquire_locks,
    build_locks,
    run_with_locks,
)
from .exceptions import ConfigurationError, DislockError, LockNotAcquiredError

logging.getLogger("dislock").addHandler(logging.NullHandler())

__all__ = [
    "ConfigurationError",
    "DislockError",
    "LeaseLock",
    "LockContext",
    "LockNotAcquiredError",
    "ScheduleLock",
    "acquire_locks",
    "build_locks",
    "run_with_locks",
]


def main() -> int:
    from .cli import main as cli_main

    return cli_main()
