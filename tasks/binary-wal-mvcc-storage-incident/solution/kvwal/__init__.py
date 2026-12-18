"""Pure-Python crash-consistent binary WAL + segmented SSTable + MVCC storage engine."""
from __future__ import annotations

from .engine import KVEngine, Transaction
from .errors import (
    ConflictError,
    CorruptionError,
    KVError,
    ReadOnlyError,
    TransactionClosedError,
)
from .fsck import VerifyReport, verify_data_dir

__all__ = [
    "KVEngine",
    "Transaction",
    "KVError",
    "ConflictError",
    "CorruptionError",
    "ReadOnlyError",
    "TransactionClosedError",
    "VerifyReport",
    "verify_data_dir",
]
