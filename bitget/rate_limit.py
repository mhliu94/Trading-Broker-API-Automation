"""Stock+ rate windows keyed by account and REST endpoint."""
from contextlib import contextmanager, ExitStack
from dataclasses import dataclass
import hashlib
import json
import math
import os
from pathlib import Path
import threading
import time

from common.errors import BrokerError, ConfigurationError
from common.locking import operation_lock


class MonitorStopped(BrokerError):
    pass


class PollDeferred(BrokerError):
    """Let the polling loop handle queued evidence while this endpoint is busy."""


@dataclass(frozen=True)
class Quota:
    limit: int
    window: float
    spacing: float = 0
    concurrency: int = 0


# Stock+ routes have fixed paths. Neither the order ID nor any other query
# parameter identifies a new quota. Asset reads have no published numeric cap.
TRADE = Quota(30, 30, spacing=.02, concurrency=1)
MARKET = Quota(10, 1, concurrency=5)
COOLDOWN_ONLY = Quota(0, 0)


def quota_for(path):
    if path.startswith("/api/v3/stockplus/trade/"):
        return TRADE
    if path.startswith("/api/v3/stockplus/market/"):
        return MARKET
    return COOLDOWN_ONLY


def _validate_bucket(bucket):
    if not isinstance(bucket, dict) or not isinstance(bucket.get("requests"), list):
        raise ValueError
    for value in [*bucket["requests"], bucket.get("cooldown"), bucket.get("completed", 0)]:
        if type(value) not in (int, float) or not math.isfinite(value):
            raise ValueError


class TradeRateLimiter:
    def __init__(self, path=None, reserve=5):
        if type(reserve) is not int or not 5 <= reserve < TRADE.limit:
            raise ConfigurationError("monitor.command_reserve must be an integer from 5 to 29")
        self.path = Path(path) if path is not None else None
        self.reserve = reserve
        self.lock = threading.Lock()
        self._slots = {}
        self._memory = {}
        if self.path is not None:
            self.boot = Path('/proc/sys/kernel/random/boot_id').read_text().strip()

    def _load(self):
        if self.path.exists():
            try:
                data = json.loads(self.path.read_text())
                if not isinstance(data, dict) or not isinstance(data.get("boot"), str):
                    raise ValueError
                if "endpoints" not in data:
                    # The old file did not identify endpoints. Apply its recent
                    # reservations conservatively during the first window.
                    _validate_bucket(data)
                    data = {"boot": data["boot"], "legacy": data, "endpoints": {}}
                if not isinstance(data["endpoints"], dict):
                    raise ValueError
                if "legacy" in data:
                    _validate_bucket(data["legacy"])
                for bucket in data["endpoints"].values():
                    _validate_bucket(bucket)
            except (ValueError, TypeError, OverflowError):
                raise ConfigurationError("Invalid Stock+ quota state; inspect before resetting") from None
            if data["boot"] == self.boot:
                return data
        return {"boot": self.boot, "endpoints": {}}

    @contextmanager
    def _state(self):
        with self.lock, ExitStack() as stack:
            if self.path is None:
                yield self._memory
                return
            stack.enter_context(operation_lock(self.path.with_suffix('.lock'), timeout=5))
            state = self._load()
            yield state
            temporary = self.path.with_name(self.path.name + f'.{os.getpid()}.tmp')
            try:
                temporary.write_text(json.dumps(state))
                os.chmod(temporary, 0o600)
                os.replace(temporary, self.path)
            finally:
                temporary.unlink(missing_ok=True)

    def _reserve(self, endpoint, quota, started, background, low_priority):
        with self._state() as state:
            now = time.monotonic()
            legacy = state.get("legacy")
            if legacy:
                legacy["requests"] = [t for t in legacy["requests"] if t + TRADE.window > now]
                if (not legacy["requests"] and legacy["cooldown"] <= now
                        and legacy.get("completed", 0) + TRADE.spacing <= now):
                    del state["legacy"]
                    legacy = None
            buckets = state.setdefault("endpoints", {})
            bucket = buckets.setdefault(endpoint, {"requests": [], "cooldown": 0.0})
            delay = max(bucket["cooldown"], legacy["cooldown"] if legacy else 0) - now
            if quota.limit:
                recent = sorted(t for t in bucket["requests"] if t + quota.window > now)
                bucket["requests"] = recent
                stamps = recent
                if quota is TRADE and legacy:
                    stamps = sorted(recent + legacy["requests"])
                    delay = max(delay, legacy.get("completed", 0) + quota.spacing - now)
                allowance = quota.limit
                if quota is TRADE and background:
                    allowance -= self.reserve
                    if low_priority and now - started < 1.2:
                        allowance = max(1, allowance - 6)
                if len(stamps) >= allowance:
                    delay = max(delay, stamps[-allowance] + quota.window - now)
                if quota.spacing and (stamps or "completed" in bucket):
                    last = max(bucket.get("completed", 0), stamps[-1] if stamps else 0)
                    delay = max(delay, last + quota.spacing - now)
                if delay <= 0:
                    recent.append(now)
            return delay

    def _claim_slot(self, stack, endpoint, count):
        if not count:
            return True
        if self.path is None:
            with self.lock:
                slots = self._slots.setdefault(endpoint, threading.BoundedSemaphore(count))
            if not slots.acquire(blocking=False):
                return False
            stack.callback(slots.release)
            return True
        # An OS lock is automatically released if a worker exits mid-request.
        key = hashlib.sha256(endpoint.encode()).hexdigest()[:16]
        for i in range(count):
            try:
                stack.enter_context(operation_lock(self.path.with_suffix(f'.{key}.{i}.lock'), timeout=0))
                return True
            except ConfigurationError:
                continue
        return False

    @contextmanager
    def request(self, path, *, background=False, low_priority=False, stop=None, defer=False):
        endpoint = path.partition("?")[0]
        quota = quota_for(endpoint)
        started = time.monotonic()
        while True:
            if stop is not None and stop.is_set():
                raise MonitorStopped("Stock+ monitor stopped")
            with ExitStack() as stack:
                if self._claim_slot(stack, endpoint, quota.concurrency):
                    delay = self._reserve(endpoint, quota, started, background, low_priority)
                    if delay <= 0:
                        try:
                            yield (time.monotonic() - started) * 1000
                        finally:
                            # Keep the deployed response-to-next-send spacing for
                            # trade calls, scoped to just this endpoint.
                            if quota.spacing:
                                with self._state() as state:
                                    state["endpoints"][endpoint]["completed"] = time.monotonic()
                        return
                else:
                    delay = .01
            if defer and (delay > .1 or time.monotonic() - started > .1):
                raise PollDeferred(endpoint)
            # Never hold a slot or the quota file lock during a rate wait.
            if stop is None:
                time.sleep(min(delay, .25))
            else:
                stop.wait(min(delay, .25))

    def throttle(self, path, retry_after=None):
        endpoint = path.partition("?")[0]
        try:
            seconds = float(retry_after)
            if not math.isfinite(seconds):
                raise ValueError
        except (ValueError, TypeError):
            seconds = quota_for(endpoint).window or TRADE.window
        with self._state() as state:
            bucket = state.setdefault("endpoints", {}).setdefault(endpoint, {"requests": [], "cooldown": 0.0})
            bucket["cooldown"] = max(bucket["cooldown"], time.monotonic() + max(.02, seconds))
