"""Channel manager for Snowpipe Streaming API."""

from __future__ import annotations

import secrets
import threading
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from typing import Optional


@dataclass
class ChannelStatus:
    """Per-channel status and committed offset in SDK format."""

    database_name: str
    schema_name: str
    pipe_name: str
    channel_name: str
    channel_status_code: str = "ACTIVE"
    latest_committed_offset_token: Optional[str] = None
    created_on_ms: int = field(default_factory=lambda: int(time.time() * 1000))
    rows_inserted: int = 0
    rows_parsed: int = 0
    rows_error_count: int = 0
    last_error_offset_upper_bound: Optional[str] = None
    last_error_message: Optional[str] = None
    last_error_timestamp: Optional[str] = None
    snowflake_avg_processing_latency_ms: int = 0

    def to_dict(self) -> dict[str, Any]:
        """Translate the SDK offset field to its REST API name."""
        result = {
            "database_name": self.database_name,
            "schema_name": self.schema_name,
            "pipe_name": self.pipe_name,
            "channel_name": self.channel_name,
            "channel_status_code": self.channel_status_code,
            "last_committed_offset_token": self.latest_committed_offset_token,
            "created_on_ms": self.created_on_ms,
            "rows_inserted": self.rows_inserted,
            "rows_parsed": self.rows_parsed,
            "rows_error_count": self.rows_error_count,
            "snowflake_avg_processing_latency_ms": self.snowflake_avg_processing_latency_ms,
        }
        if self.last_error_offset_upper_bound:
            result["last_error_offset_upper_bound"] = self.last_error_offset_upper_bound
        if self.last_error_message:
            result["last_error_message"] = self.last_error_message
        if self.last_error_timestamp:
            result["last_error_timestamp"] = self.last_error_timestamp
        return result


@dataclass
class Channel:
    """Represents a streaming channel."""

    database_name: str
    schema_name: str
    pipe_name: str
    channel_name: str
    status: ChannelStatus
    continuation_token: str
    client_sequencer: int = 0
    row_sequencer: int = 0

    @property
    def key(self) -> str:
        """Return the unique key for this channel."""
        return f"{self.database_name}.{self.schema_name}.{self.pipe_name}.{self.channel_name}".upper()


class ChannelManager:
    """Serialize access to the local streaming channels."""

    def __init__(self) -> None:
        self._channels: dict[str, Channel] = {}
        self._lock = threading.RLock()

    def _get_channel_unlocked(
        self, database: str, schema: str, pipe: str, channel_name: str
    ) -> Channel | None:
        """Get a channel by its identifiers. Must be called with lock held."""
        key = self._make_key(database, schema, pipe, channel_name)
        return self._channels.get(key)

    def _generate_continuation_token(self, channel: Channel) -> str:
        """Generate a continuation token for the channel."""
        return f"ct_{channel.key}_{channel.client_sequencer}_{channel.row_sequencer}_{secrets.token_urlsafe(8)}"

    def _make_key(
        self, database: str, schema: str, pipe: str, channel_name: str
    ) -> str:
        """Create a unique key for a channel."""
        return f"{database}.{schema}.{pipe}.{channel_name}".upper()

    def open_channel(
        self,
        database: str,
        schema: str,
        pipe: str,
        channel_name: str,
        offset_token: Optional[str] = None,
    ) -> Channel:
        """Open a channel and invalidate its previous continuation token."""
        key = self._make_key(database, schema, pipe, channel_name)

        with self._lock:
            if key in self._channels:
                channel = self._channels[key]
                channel.client_sequencer += 1
                channel.continuation_token = self._generate_continuation_token(channel)
                if offset_token:
                    channel.status.latest_committed_offset_token = offset_token
                return channel

            status = ChannelStatus(
                database_name=database.upper(),
                schema_name=schema.upper(),
                pipe_name=pipe.upper(),
                channel_name=channel_name.upper(),
                latest_committed_offset_token=offset_token,
            )
            channel = Channel(
                database_name=database.upper(),
                schema_name=schema.upper(),
                pipe_name=pipe.upper(),
                channel_name=channel_name.upper(),
                status=status,
                continuation_token="",
            )
            channel.continuation_token = self._generate_continuation_token(channel)
            self._channels[key] = channel
            return channel

    def get_channel(
        self, database: str, schema: str, pipe: str, channel_name: str
    ) -> Channel | None:
        """Get a channel by its identifiers."""
        with self._lock:
            return self._get_channel_unlocked(database, schema, pipe, channel_name)

    def drop_channel(
        self, database: str, schema: str, pipe: str, channel_name: str
    ) -> bool:
        """Drop a channel. Returns True if channel existed and was dropped."""
        key = self._make_key(database, schema, pipe, channel_name)
        with self._lock:
            if key in self._channels:
                del self._channels[key]
                return True
            return False

    def validate_continuation_token(
        self, database: str, schema: str, pipe: str, channel_name: str, token: str
    ) -> Channel | None:
        """Return the channel only if the token is current."""
        with self._lock:
            channel = self._get_channel_unlocked(database, schema, pipe, channel_name)
            if channel is None:
                return None

            if token != channel.continuation_token:
                return None

            return channel

    def append_rows(
        self,
        database: str,
        schema: str,
        pipe: str,
        channel_name: str,
        row_count: int,
        offset_token: str | None = None,
    ) -> Channel | None:
        """Update counters and issue a new token after a successful batch."""
        with self._lock:
            channel = self._get_channel_unlocked(database, schema, pipe, channel_name)
            if channel is None:
                return None

            channel.row_sequencer += 1
            channel.status.rows_inserted += row_count
            channel.status.rows_parsed += row_count
            if offset_token:
                channel.status.latest_committed_offset_token = offset_token
            channel.continuation_token = self._generate_continuation_token(channel)
            return channel

    def get_bulk_status(
        self, database: str, schema: str, pipe: str, channel_names: list[str]
    ) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]]]:
        """Return the Java SDK status list and the Python SDK status mapping."""
        with self._lock:
            channels_list: list[dict[str, Any]] = []
            channel_statuses: dict[str, dict[str, Any]] = {}
            for name in channel_names:
                channel = self._get_channel_unlocked(database, schema, pipe, name)
                if channel:
                    channels_list.append(
                        {
                            "status_code": 0,
                            "channel_name": channel.channel_name,
                            "database_name": channel.database_name,
                            "schema_name": channel.schema_name,
                            "pipe_name": channel.pipe_name,
                            "persisted_offset_token": channel.status.latest_committed_offset_token,
                            "latest_committed_offset_token": channel.status.latest_committed_offset_token,
                            "offset_token": channel.status.latest_committed_offset_token,
                            "persisted_client_sequencer": channel.client_sequencer,
                            "persisted_row_sequencer": channel.row_sequencer,
                        }
                    )
                    # The SDK looks up each name using the original request casing.
                    channel_statuses[name] = channel.status.to_dict()
            return channels_list, channel_statuses
