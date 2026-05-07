class DislockError(Exception):
    """Base exception for the library."""


class ConfigurationError(DislockError):
    """Raised when the lock configuration is invalid."""


class LockNotAcquiredError(DislockError):
    """Raised when a lock is already owned by another process."""
