from collections.abc import AsyncIterator, Mapping
from typing import Final, final

__all__ = ["MAX_RECORD_LEN", "Log", "Reader", "Record", "Store", "Swept", "Writer"]

MAX_RECORD_LEN: Final[int]
"""The largest record a writer accepts, just under 64 MiB."""

@final
class Store:
    """An object store that supports conditional writes, such as S3, GCS or Azure Blob Storage."""

    def __new__(cls, url: str, options: Mapping[str, str] | None = None) -> Store:
        """Opens the store at `url`, such as `s3://bucket/prefix`, `gs://bucket`,
        `az://container` or `memory://`.

        The store reads its configuration from the `AWS_*`, `GOOGLE_*` and `AZURE_*` environment
        variables, and `options` override them, for example `{"aws_region": "eu-west-1"}`. Each
        `memory://` store is a separate, empty store. Logs that share a store share its
        connections.
        """

@final
class Log:
    """A log stored under `path` in a store.

    Creating a log does no IO. The log's objects are created by its first writer. Times are in
    seconds, and options that are not given keep the defaults of the Rust crate.
    """

    def __new__(
        cls,
        store: Store,
        path: str,
        *,
        request_timeout: float | None = None,
        max_pending_bytes: int | None = None,
        max_batch_bytes: int | None = None,
        linger: float | None = None,
        pipeline_depth: int | None = None,
        deletion_grace: float | None = None,
        compaction: bool = True,
        max_poll_delay: float | None = None,
    ) -> Log:
        """
        Args:
            request_timeout: A store request that takes longer fails and is retried. 30 by default.
            max_pending_bytes: Appends wait while the records that are not durable yet take up
                this many bytes. 64 MiB by default.
            max_batch_bytes: Upper bound on the length of a segment. 8 MiB by default.
            linger: How long a batch waits for more records before it is written. 0.005 by
                default.
            pipeline_depth: Segment writes that may be in flight at once. 1 by default.
            deletion_grace: How long trimmed segments stay readable. 300 by default.
            compaction: Whether the writer merges segments into chunks, so that reading the log
                from the start takes fewer requests.
            max_poll_delay: Longest wait between polls of a reader that has caught up. 1 by
                default.
        """

    async def writer(self) -> Writer:
        """Claims the log, creating it if needed, and fences the previous writer.

        Raises `ContendedError` if the previous writer kept committing throughout the claim.
        """

    def read_from(self, offset: int) -> Reader:
        """Reads records from `offset` onwards and keeps following the tail.

        Reading a log that does not exist yet waits for its first writer.
        """

    async def sweep(self) -> Swept:
        """Deletes orphans: objects that a late write created after the writer had deleted them.

        A sweep needs permission to list the log's objects. It needs no claim and may run in any
        process, alongside the writer and readers.
        """

@final
class Writer:
    """The only writer of a log until another writer claims it.

    Once a commit fails, the writer stops, and every later call raises the same error. Dropping
    the writer stops it.
    """

    @property
    def epoch(self) -> int:
        """Epoch of this writer's claim. Newer claims have higher epochs."""

    @property
    def start_offset(self) -> int:
        """Offset of this writer's first append. Every record below it was committed before the
        claim, so a process that rebuilds its state from the log has seen everything once it has
        read up to here."""

    async def append(self, record: bytes | bytearray) -> int:
        """Appends a record and returns its offset once it is durable.

        Appends that run concurrently, for example with `asyncio.gather`, are committed together.
        Raises `ValueError` if the record is larger than `MAX_RECORD_LEN`.
        """

    async def trim_before(self, offset: int) -> None:
        """Trims every record below `offset`.

        Raises `UnavailableError` if the store kept failing. The log may or may not be trimmed
        then, and the writer keeps running, so the trim can simply be requested again.
        """

@final
class Reader(AsyncIterator[Record]):
    """Records in offset order, waiting for new records at the tail.

    The iterator ends by raising its first error. Open a new reader to continue, for example from
    the offset after the last record received.
    """

    def __aiter__(self) -> Reader: ...
    async def __anext__(self) -> Record: ...

@final
class Record:
    @property
    def offset(self) -> int: ...
    @property
    def data(self) -> bytes: ...

@final
class Swept:
    """The orphans a sweep deleted."""

    @property
    def segments(self) -> int: ...
    @property
    def chunks(self) -> int: ...
