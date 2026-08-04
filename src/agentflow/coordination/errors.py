class CoordinationError(Exception):
    """Base class for temporary coordination failures."""


class CoordinationUnavailableError(CoordinationError):
    """Redis could not complete a coordination operation."""


class RunLockUnavailableError(CoordinationError):
    """Another worker currently owns the run lock."""


class RunLockLostError(CoordinationError):
    """The worker no longer owns the run lock."""
