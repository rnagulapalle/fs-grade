"""Exception hierarchy for kvwal."""
from __future__ import annotations


class KVError(Exception):
    """Base error for kvwal storage engine operations."""


class ConflictError(KVError):
    """Raised when a transaction cannot commit due to a concurrency conflict."""


class CorruptionError(KVError):
    """Raised when on-disk binary structures fail integrity validation."""


class ReadOnlyError(KVError):
    """Raised when a write is attempted inside a read-only transaction."""


class TransactionClosedError(KVError):
    """Raised when an operation is attempted on a committed or aborted transaction."""
