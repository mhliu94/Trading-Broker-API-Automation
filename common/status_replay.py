"""Best-effort, read-only recovery of an exact Nextgen order-status snapshot.

Vendored with each standalone worker. The normal publisher owns sequencing,
pending delivery and broker reads. This path has no financial execution API.
"""

import logging
import threading
import time
from datetime import datetime

LOG = logging.getLogger(__name__)
_FIELDS = {"type", "ts", "account_id", "target_command_id", "target_order_id"}


def _identifier(value):
    return isinstance(value, str) and 0 < len(value) <= 256 and value.strip() == value


class StatusReplay:
    """One background read at a time. Dropped requests are safe to repeat."""

    def __init__(self, account, lookup, send):
        self.account = account
        self._lookup = lookup
        self._send = send
        self._next = 0.0
        self._thread = None

    def accept(self, payload):
        """Called only by the intake thread, before any execution or refusal."""
        if not isinstance(payload, dict) or payload.get("type") != "REPLAY_ORDER_STATUS":
            return False
        # Even malformed or foreign lookups never enter the trading dispatcher.
        if payload.get("account_id") != self.account or payload.keys() - _FIELDS:
            return True
        command = payload.get("target_command_id")
        ticket = payload.get("target_order_id")
        if not _identifier(command) or ("target_order_id" in payload and not _identifier(ticket)):
            return True
        try:
            stamp = datetime.fromisoformat(payload["ts"].replace("Z", "+00:00"))
            if stamp.utcoffset() is None or not -5 <= time.time() - stamp.timestamp() <= 60:
                return True
        except (AttributeError, KeyError, ValueError, TypeError, OverflowError, OSError):
            return True
        now = time.monotonic()
        if now < self._next or (self._thread is not None and self._thread.is_alive()):
            return True
        self._next = now + 1
        self._thread = threading.Thread(
            target=self._reply, args=(command, ticket), name="status-replay", daemon=True
        )
        self._thread.start()
        return True

    def _reply(self, command, ticket):
        try:
            snapshot = self._lookup(command, ticket)
            if (
                not snapshot
                or snapshot.get("account_id") != self.account
                or snapshot.get("command_id") != command
                or not _identifier(snapshot.get("order_id"))
                or (ticket is not None and snapshot["order_id"] != ticket)
                or snapshot.get("schema_version") != 1
                or type(snapshot.get("sequence")) is not int
                or not 0 <= snapshot["sequence"] <= 9007199254740991
            ):
                return
            self._send(snapshot)
        except Exception as exc:
            LOG.warning("Status replay deferred (%s). Original delivery state retained.", type(exc).__name__)

    def close(self):
        if self._thread is not None:
            self._thread.join(timeout=5)
