import asyncio
import time
from datetime import datetime, timezone

from station.errors import ExternalError, InternalError

GLOBAL_ACCT = "*"
COUNTER_KEYS = (
    "messages",
    "reserved_micros",
    "settled_micros",
    "searches",
    "reserved_search_micros",
    "settled_search_micros",
)
LEDGER_FIELDS = COUNTER_KEYS + ("provider_blocked",)


def utc_day():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def require_ledger_key(day, acct_id):
    if type(day) is not str or not day:
        raise ExternalError("lia day is required")
    if type(acct_id) is not str or not acct_id or acct_id == GLOBAL_ACCT:
        raise ExternalError("lia acct_id is required")


def empty_ledger():
    return {key: 0 for key in LEDGER_FIELDS}


def ledger_row(record):
    row = empty_ledger()
    if record is None:
        return row
    for key in LEDGER_FIELDS:
        row[key] = int(record[key])
    return row


def blank_delta():
    delta = {key: 0 for key in COUNTER_KEYS}
    delta["block"] = False
    return delta


def text_tokens(text):
    count = len(text) // 4
    if count > 0:
        return count
    if text:
        return 1
    return 0


def derive_limits(daily_usd_micros, max_models, search_fraction, search_enabled, free_micros, reply_micros, search_call_micros, min_paid_micros):
    if search_enabled:
        search_cap_micros = int(round(daily_usd_micros * search_fraction))
    else:
        search_cap_micros = 0
    chat_usd_micros = daily_usd_micros - search_cap_micros
    if search_enabled and (search_call_micros < 1 or search_cap_micros < search_call_micros):
        raise ExternalError("daily_usd_cap cannot buy one search")
    if chat_usd_micros < min_paid_micros:
        raise ExternalError("daily_usd_cap cannot buy one reply unit")
    if reply_micros < 1:
        raise ExternalError("reply price must be positive")
    chat_cap = free_micros + chat_usd_micros
    per_user_micros = chat_cap // max_models
    if per_user_micros < 1:
        raise ExternalError("max_models exceed the chat cap")
    if per_user_micros < reply_micros:
        raise ExternalError("per-user share cannot cover one reply")
    if search_enabled:
        global_searches = search_cap_micros // search_call_micros
        per_user_searches = global_searches // max_models
        if global_searches >= 1 and per_user_searches < 1:
            per_user_searches = 1
    else:
        global_searches = 0
        per_user_searches = 0
    return {
        "free_micros": free_micros,
        "paid_chat_micros": chat_usd_micros,
        "chat_cap": chat_cap,
        "per_user_micros": per_user_micros,
        "search_micros": search_call_micros,
        "search_cap_micros": search_cap_micros,
        "global_searches": global_searches,
        "per_user_searches": per_user_searches,
        "per_user_messages": per_user_micros // reply_micros,
    }


def held_micros(row):
    return row["settled_micros"] + row["reserved_micros"]


def held_search_micros(row):
    return row["settled_search_micros"] + row["reserved_search_micros"]


def _spends(delta):
    for key in COUNTER_KEYS:
        if delta[key] > 0:
            return True
    return False


def billable_micros(row, free_micros):
    over = held_micros(row) - free_micros
    if over < 0:
        over = 0
    return held_search_micros(row) + over


def _over(new, old, cap):
    return new > cap and new > old


def _cap_reason(before_global, before_user, global_row, user_row, caps):
    if caps is None:
        return ""
    if _over(user_row["messages"], before_user["messages"], caps["per_user_messages"]):
        return "messages"
    if _over(held_micros(user_row), held_micros(before_user), caps["per_user_micros"]):
        return "user_micros"
    if _over(user_row["searches"], before_user["searches"], caps["per_user_searches"]):
        return "user_searches"
    if _over(held_micros(global_row), held_micros(before_global), caps["chat_cap"]):
        return "chat"
    if _over(held_search_micros(global_row), held_search_micros(before_global), caps["search_cap_micros"]):
        return "search_cap"
    new_bill = billable_micros(global_row, caps["free_micros"])
    old_bill = billable_micros(before_global, caps["free_micros"])
    if _over(new_bill, old_bill, caps["daily_usd_micros"]):
        return "usd"
    if _over(global_row["searches"], before_global["searches"], caps["global_searches"]):
        return "searches"
    return ""


def apply_counters(global_row, user_row, delta, caps):
    if global_row["provider_blocked"] and _spends(delta):
        return global_row, user_row, "blocked"
    updated_global = dict(global_row)
    updated_user = dict(user_row)
    for key in COUNTER_KEYS:
        updated_global[key] += delta[key]
        updated_user[key] += delta[key]
        if updated_global[key] < 0 or updated_user[key] < 0:
            raise InternalError("lia ledger went negative")
    if delta["block"]:
        updated_global["provider_blocked"] = 1
        updated_user["provider_blocked"] = 1
    reason = _cap_reason(global_row, user_row, updated_global, updated_user, caps)
    if reason:
        return global_row, user_row, reason
    return updated_global, updated_user, ""


def search_open(global_row, user_row, settings):
    if not settings.search_enabled:
        return False
    if global_row["provider_blocked"]:
        return False
    if user_row["searches"] >= settings.per_user_searches:
        return False
    if global_row["searches"] >= settings.global_searches:
        return False
    paid_used = held_micros(global_row) - settings.free_micros
    if paid_used < 0:
        paid_used = 0
    paid_left = settings.paid_chat_micros - paid_used
    if settings.paid_chat_micros <= 0 or paid_left * 5 < settings.paid_chat_micros:
        return False
    search_left = settings.search_cap_micros - held_search_micros(global_row)
    if settings.search_cap_micros <= 0 or search_left * 5 < settings.search_cap_micros:
        return False
    if search_left < settings.search_micros:
        return False
    return True


def refuse_text(reason):
    if reason in ("messages", "user_micros", "user_searches"):
        return "Daily usage reached."
    return "Daily free limit reached. It resets at 00:00 UTC."


def slow_text(settings):
    seconds = int(1 / settings.per_user_rps)
    if seconds < 1:
        seconds = 1
    return "Slow down. One message every %d seconds." % seconds


class TokenBucket:
    def __init__(self, rps, burst):
        self.rps = rps
        self.burst = burst
        self.tokens = float(burst)
        self.updated = time.monotonic()

    def _fill(self):
        now = time.monotonic()
        self.tokens = min(float(self.burst), self.tokens + (now - self.updated) * self.rps)
        self.updated = now

    def available(self):
        self._fill()
        return self.tokens >= 1

    def take(self):
        self._fill()
        if self.tokens < 1:
            return False
        self.tokens -= 1
        return True


class Gate:
    def __init__(self, settings):
        self.settings = settings
        self.global_bucket = TokenBucket(settings.global_rps, settings.global_burst)
        self.user_buckets = {}
        self.global_inflight = 0
        self.user_inflight = {}
        self.waiting = {}
        self.lock = asyncio.Lock()

    def _user_bucket(self, acct_id):
        bucket = self.user_buckets.get(acct_id)
        if bucket is None:
            bucket = TokenBucket(self.settings.per_user_rps, self.settings.per_user_burst)
            self.user_buckets[acct_id] = bucket
        return bucket

    def _ready(self, acct_id):
        if self.global_inflight >= self.settings.max_in_flight:
            return False
        if self.user_inflight.get(acct_id, 0) >= self.settings.per_user_in_flight:
            return False
        if not self.global_bucket.available():
            return False
        if not self._user_bucket(acct_id).available():
            return False
        return True

    def _oldest_ready(self):
        ready = []
        for acct_id in self.waiting:
            if self._ready(acct_id):
                ready.append(acct_id)
        if not ready:
            return ""
        ready.sort(key=lambda acct_id: self.waiting[acct_id])
        return ready[0]

    def _take_now(self, acct_id):
        if not self.global_bucket.take() or not self._user_bucket(acct_id).take():
            raise InternalError("lia gate token missing")
        self.global_inflight += 1
        self.user_inflight[acct_id] = self.user_inflight.get(acct_id, 0) + 1

    def _pipe_open(self):
        if self.waiting:
            return False
        if self.global_inflight >= self.settings.max_in_flight:
            return False
        return self.global_bucket.available()

    async def acquire(self, acct_id):
        async with self.lock:
            if acct_id in self.waiting:
                return "busy"
            if not self.waiting and self._ready(acct_id):
                self._take_now(acct_id)
                return ""
            own_bucket = self._user_bucket(acct_id)
            own_room = self.user_inflight.get(acct_id, 0) < self.settings.per_user_in_flight
            if self._pipe_open() and own_room and not own_bucket.available():
                return "rate"
            arrived = time.monotonic()
            self.waiting[acct_id] = arrived
            deadline = arrived + self.settings.queue_wait_s
        try:
            while True:
                async with self.lock:
                    if acct_id not in self.waiting:
                        return "busy"
                    if self._oldest_ready() == acct_id:
                        self.waiting.pop(acct_id, None)
                        self._take_now(acct_id)
                        return ""
                    left = deadline - time.monotonic()
                if left <= 0:
                    async with self.lock:
                        self.waiting.pop(acct_id, None)
                    return "busy"
                await asyncio.sleep(min(0.05, left))
        except asyncio.CancelledError:
            async with self.lock:
                self.waiting.pop(acct_id, None)
            raise

    async def release(self, acct_id):
        async with self.lock:
            if self.global_inflight <= 0:
                raise InternalError("lia in-flight went negative")
            self.global_inflight -= 1
            left = self.user_inflight.get(acct_id, 0) - 1
            if left < 0:
                raise InternalError("lia in-flight went negative")
            if left == 0:
                self.user_inflight.pop(acct_id, None)
            else:
                self.user_inflight[acct_id] = left
