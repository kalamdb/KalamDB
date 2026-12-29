"""Type stubs for the kalamdb Python SDK."""

from typing import Any, Callable, Optional

CheckpointCallback = Callable[[dict[str, str]], None]
ErrorCallback = Callable[[dict[str, Any]], None]

class KalamError(Exception):
    """Base class for all KalamDB SDK errors."""

class KalamConnectionError(KalamError):
    """Network, WebSocket, or timeout error."""

class KalamAuthError(KalamError):
    """Authentication failure (bad credentials, expired token)."""

class KalamServerError(KalamError):
    """Server returned an error response."""

class KalamConfigError(KalamError):
    """Invalid client configuration."""

class Auth:
    """Authentication helper."""

    @staticmethod
    def basic(username: str, password: str) -> dict[str, str]:
        """Create basic auth credentials."""
        ...

    @staticmethod
    def jwt(token: str) -> dict[str, str]:
        """Create JWT auth credentials."""
        ...

class KalamClient:
    """KalamDB client for executing SQL queries and subscribing to changes.

    Example::

        from kalamdb import KalamClient, Auth

        client = KalamClient("http://localhost:2900", Auth.basic("admin", "pass"))
        rows = await client.query_rows("SELECT * FROM app.users")
        await client.disconnect()
    """

    def __init__(
        self,
        url: str,
        auth: dict[str, str],
        options: dict[str, Any] | None = None,
    ) -> None:
        """Create a new KalamDB client.

        Args:
            url: Server URL (e.g. "http://localhost:2900")
            auth: Auth credentials from Auth.basic() or Auth.jwt()
            options: Optional client settings:
                - timeout_seconds (float): per-request timeout (default 30)
                - max_retries (int): max HTTP retry attempts (default 3)
                - http_pool_max_idle_per_host (int): max idle HTTP keep-alive connections
        """
        ...

    def __repr__(self) -> str: ...

    async def connect(self) -> None:
        """Explicitly connect and authenticate now rather than lazily on first query."""
        ...

    async def query(
        self, sql: str, params: list[Any] | None = None
    ) -> dict[str, Any]:
        """Execute SQL and return the full query response.

        Args:
            sql: SQL query, optionally with $1, $2, ... placeholders.
            params: Values to bind to the placeholders.
        """
        ...

    async def query_rows(
        self, sql: str, params: list[Any] | None = None
    ) -> list[dict[str, Any]]:
        """Execute SQL and return rows from the first result set.

        Args:
            sql: SQL query, optionally with $1, $2, ... placeholders.
            params: Values to bind to the placeholders.
        """
        ...

    async def query_with_files(
        self,
        sql: str,
        files: dict[str, FileUpload | tuple[str, bytes] | tuple[str, bytes, str]],
        params: list[Any] | None = None,
    ) -> dict[str, Any]:
        """Execute SQL with file uploads.

        Args:
            sql: SQL query with FILE("name") placeholders.
            files: Dict mapping placeholder to (filename, bytes) or (filename, bytes, mime).
            params: Optional values for $1, $2, ... placeholders.
        """
        ...

    async def download_file(
        self,
        file_ref: FileRef,
        namespace: str,
        table: str,
        target_user_id: str | None = None,
    ) -> FileDownload:
        """Download bytes and HTTP metadata for a FileRef returned from a query row."""
        ...

    async def insert(self, table: str, data: dict[str, Any]) -> None:
        """Insert a row into a table."""
        ...

    async def delete(
        self,
        table: str,
        row_id: Any,
        pk_column: str = "id",
    ) -> None:
        """Delete a row by primary key value.

        Args:
            table: Fully qualified table name.
            row_id: The primary key value.
            pk_column: Name of the primary key column (default: "id").
        """
        ...

    def notify_network_change(self, interfaces: Optional[list[str]]) -> bool:
        """Publish a network hint. Use [] for offline and None for observer loss."""
        ...

    async def disconnect(self) -> None:
        """Disconnect the client."""
        ...

    async def consume(
        self,
        topic: str,
        group_id: str,
        start: str = "latest",
        *,
        partition_id: int | None = None,
        max_records: int | None = None,
    ) -> "Consumer":
        """Create a topic consumer (Kafka-style pub/sub).

        Args:
            topic: Topic to consume from.
            group_id: Consumer group identifier (tracks per-group offsets).
            start: Where to start: "earliest" or "latest" (default "latest").
            partition_id: Optional partition index (default 0).
            max_records: Optional maximum records per poll batch.
        """
        ...

    async def sync(
        self, sql: str, *, subscription_id: str | None = None,
        batch_size: int = 1000, checkpoint: dict[str, Any] | None = None,
    ) -> "SyncEvents": ...

    async def live_events(
        self,
        sql: str,
        *,
        batch_size: int | None = None,
        last_rows: int | None = None,
        from_: int | str | None = None,
        auto_fetch_batches: bool | None = None,
        on_checkpoint: CheckpointCallback | None = None,
        on_error: ErrorCallback | None = None,
    ) -> "LiveEvents":
        """Open a low-level live event stream for a SQL query."""
        ...

    async def live(
        self,
        sql: str,
        *,
        batch_size: int | None = None,
        last_rows: int | None = None,
        from_: int | str | None = None,
        auto_fetch_batches: bool | None = None,
        limit: int | None = None,
        key_columns: list[str] | None = None,
        on_checkpoint: CheckpointCallback | None = None,
    ) -> "LiveRows":
        """Open a materialized live row stream for a SQL query."""
        ...

    async def live_table(
        self,
        table: str,
        *,
        batch_size: int | None = None,
        last_rows: int | None = None,
        from_: int | str | None = None,
        auto_fetch_batches: bool | None = None,
        limit: int | None = None,
        key_columns: list[str] | None = None,
        on_checkpoint: CheckpointCallback | None = None,
    ) -> "LiveRows":
        """Open a materialized live row stream for SELECT * FROM table."""
        ...

    async def __aenter__(self) -> "KalamClient": ...
    async def __aexit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> None: ...


class SyncEvents:
    def __aiter__(self) -> "SyncEvents": ...
    async def __anext__(self) -> dict[str, Any]: ...
    async def next(self) -> dict[str, Any]: ...
    async def close(self) -> None: ...
    async def __aenter__(self) -> "SyncEvents": ...
    async def __aexit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> None: ...
    def __repr__(self) -> str: ...

class LiveEvents:
    """Low-level live event stream. Iterate with `async for event in events`."""

    async def next(self) -> dict[str, Any]:
        """Get the next change event.

        Raises StopAsyncIteration when the stream ends.
        """
        ...

    async def close(self) -> None:
        """Close the live event stream."""
        ...

    async def __aenter__(self) -> "LiveEvents": ...
    async def __aexit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> None: ...
    def __aiter__(self) -> "LiveEvents": ...
    async def __anext__(self) -> dict[str, Any]: ...
    def __repr__(self) -> str: ...


class LiveRows:
    """Materialized live row stream. Iterate with `async for rows in live`."""

    async def next(self) -> list[dict[str, Any]]:
        """Get the next materialized row snapshot."""
        ...

    async def close(self) -> None:
        """Close the live row stream."""
        ...

    async def __aenter__(self) -> "LiveRows": ...
    async def __aexit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> None: ...
    def __aiter__(self) -> "LiveRows": ...
    async def __anext__(self) -> list[dict[str, Any]]: ...
    def __repr__(self) -> str: ...


class Consumer:
    """Topic consumer for Kafka-style pub/sub."""

    async def poll(self) -> list[dict[str, Any]]:
        """Poll for the next batch of records. Empty list if none available.

        Records are NOT automatically marked as processed — you must call
        `mark_processed(record)` for each one you've handled before calling
        `commit()`.
        """
        ...

    async def mark_processed(self, record: dict[str, Any]) -> None:
        """Mark a record as successfully processed, so `commit()` will ack it."""
        ...

    async def commit(self) -> None:
        """Commit offsets of all records that have been marked as processed."""
        ...

    async def position(self) -> int:
        """Return the next offset reported by the most recent poll."""
        ...

    async def close(self) -> None:
        """Close the consumer."""
        ...

    def __aiter__(self) -> "Consumer": ...
    async def __anext__(self) -> dict[str, Any]: ...
    async def __aenter__(self) -> "Consumer": ...
    async def __aexit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> None: ...
    def __repr__(self) -> str: ...


class FileRef:
    """Typed FILE column reference, stored as JSON in the column."""

    def __init__(
        self,
        id: str,
        sub: str,
        name: str,
        size: int,
        mime: str,
        sha256: str,
        shard: Optional[int] = None,
    ) -> None: ...

    @staticmethod
    def from_value(value: Any) -> Optional["FileRef"]:
        """Parse a wire value (JSON string or mapping); None when it is not a file."""
        ...

    @property
    def id(self) -> str: ...
    @property
    def sub(self) -> str: ...
    @property
    def name(self) -> str: ...
    @property
    def size(self) -> int: ...
    @property
    def mime(self) -> str: ...
    @property
    def sha256(self) -> str: ...
    @property
    def shard(self) -> Optional[int]: ...

    def is_image(self) -> bool: ...
    def is_pdf(self) -> bool: ...
    def format_size(self) -> str: ...
    def download_url(self, base_url: str, namespace: str, table: str) -> str: ...
    def relative_url(self, namespace: str, table: str) -> str: ...

    def to_dict(self) -> dict[str, Any]:
        """Dict form matching the stored JSON, for writing the reference back."""
        ...

    def __repr__(self) -> str: ...


class FileUpload:
    """Multipart upload payload for a SQL `FILE("placeholder")` expression."""

    def __init__(
        self,
        placeholder: str,
        filename: str,
        data: bytes,
        mime: Optional[str] = None,
    ) -> None: ...

    def __repr__(self) -> str: ...


class FileDownload:
    """Bytes and HTTP metadata from a file download response."""

    @property
    def bytes(self) -> bytes: ...
    @property
    def content_type(self) -> Optional[str]: ...
    @property
    def content_disposition(self) -> Optional[str]: ...
    def __repr__(self) -> str: ...
