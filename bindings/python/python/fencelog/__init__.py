"""Append-only logs in an object storage bucket, with one fenced writer and any number of readers."""

from fencelog._fencelog import MAX_RECORD_LEN, Log, Reader, Record, Store, Swept, Writer

__all__ = [
    "MAX_RECORD_LEN",
    "ContendedError",
    "CorruptError",
    "FencedError",
    "FencelogError",
    "Log",
    "Reader",
    "Record",
    "Store",
    "Swept",
    "TrimmedError",
    "UnavailableError",
    "Writer",
]


class FencelogError(Exception):
    """Base class of the errors Fencelog raises. Invalid arguments raise `ValueError` instead."""


class FencedError(FencelogError):
    """A newer writer has claimed the log, so this process should stop writing.

    Appends that were not acknowledged may or may not be in the log.
    """


class TrimmedError(FencelogError):
    """The requested records were trimmed. `trim_before` is the first offset still in the log."""

    trim_before: int

    def __init__(self, message: str, trim_before: int) -> None:
        super().__init__(message)
        self.trim_before = trim_before


class CorruptError(FencelogError):
    """Stored data failed validation."""


class UnavailableError(FencelogError):
    """Object storage kept failing after all retries.

    Appends that were not acknowledged may or may not be in the log. Claim a new writer to find
    out: the log below its `start_offset` is final.
    """


class ContendedError(FencelogError):
    """A claim gave up because the previous writer kept committing. A later claim may succeed."""
