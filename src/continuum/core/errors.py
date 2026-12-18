"""Errors surfaced at the local execution boundary."""


class ContinuumError(Exception):
    """Base class for checked Continuum errors."""


class ConfigError(ContinuumError):
    pass


class CapabilityError(ContinuumError):
    pass


class InvalidBoundaryError(ContinuumError):
    pass


class ConsistencyError(ContinuumError):
    pass


class ArtifactIntegrityError(ContinuumError):
    pass


class ArtifactWriteError(ContinuumError):
    pass


class SchemaVersionError(ArtifactIntegrityError):
    pass


class RestoreMismatchError(ContinuumError):
    pass


class IsolationError(ContinuumError):
    pass


class BudgetExceeded(ContinuumError):
    pass


class EvaluationError(ContinuumError):
    pass


class ExecutionError(ContinuumError):
    pass


class LeaseLost(ContinuumError):
    pass


class JobCancelled(ContinuumError):
    pass


class ProposalDeadlineExceeded(JobCancelled):
    """A proposal exhausted its own budget before the attempt deadline."""
