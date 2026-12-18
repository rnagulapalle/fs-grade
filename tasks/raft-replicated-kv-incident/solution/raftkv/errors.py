"""Exception hierarchy for raftkv."""
from __future__ import annotations


class RaftError(Exception):
    """Base error for raftkv operations."""


class NotLeaderError(RaftError):
    """Raised when a client request hits a node that is not the current leader."""

    def __init__(
        self,
        message: str = "node is not leader",
        *,
        leader_id: str | None = None,
        leader_url: str | None = None,
    ) -> None:
        super().__init__(message)
        self.leader_id = leader_id
        self.leader_url = leader_url


class ClusterUnavailableError(RaftError):
    """Raised when a quorum cannot be reached or an operation times out."""


class StorageCorruptionError(RaftError):
    """Raised when on-disk metadata, WAL frames, or snapshots fail integrity checks."""


class ProtocolError(RaftError):
    """Raised when an RPC or client payload is malformed."""


class ConflictError(RaftError):
    """Raised on conflicting state transitions."""
