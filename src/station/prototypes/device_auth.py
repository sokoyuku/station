import asyncio
import time
from dataclasses import dataclass, field

from station import logger
from station.prototypes.copyfmt import copy_commands, copy_span
from station.prototypes.model_config import CONFIG_POLICY_HINT, SECRET_DELETE_HINT
from station.runtime import values
from station.timeouts import process_stop_timeout_s, BoundedLock, DeadlineExceeded, wait


class LoginBurstBusy(RuntimeError):
    def __init__(self):
        super().__init__("device login is busy, try again")


class _LoginBurst:
    def __init__(self):
        self._inflight = {}
        self._waiters = {}
        self._delay_until = {}
        self._lock = asyncio.Lock()

    def _drop_waiter(self, key, fut):
        queue = self._waiters.get(key)
        if queue is None or fut not in queue:
            return False
        queue.remove(fut)
        return True

    def _wake_next(self, key):
        queue = self._waiters.get(key) or []
        while queue:
            nxt = queue.pop(0)
            if not nxt.done():
                nxt.set_result(None)
                return

    async def acquire(self, key, limit, deadline):
        announced = False
        woken = False
        while True:
            fut = None
            wait_s = 0.0
            async with self._lock:
                now = time.monotonic()
                wait_s = self._delay_until.get(key, 0) - now
                if wait_s <= 0 and self._inflight.get(key, 0) < limit:
                    self._inflight[key] = self._inflight.get(key, 0) + 1
                    return
                if now >= deadline:
                    if woken:
                        self._wake_next(key)
                    raise LoginBurstBusy()
                if wait_s <= 0:
                    woken = False
                    if not announced:
                        logger.info("device login burst wait key=%s limit=%s", key, limit)
                        announced = True
                    fut = asyncio.get_running_loop().create_future()
                    self._waiters.setdefault(key, []).append(fut)
                else:
                    wait_s = min(wait_s, deadline - now)
            if fut is None:
                await asyncio.sleep(wait_s)
                continue
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                async with self._lock:
                    self._drop_waiter(key, fut)
                raise LoginBurstBusy()
            try:
                await asyncio.wait_for(asyncio.shield(fut), remaining)
            except asyncio.TimeoutError:
                async with self._lock:
                    if not self._drop_waiter(key, fut):
                        self._wake_next(key)
                raise LoginBurstBusy()
            except asyncio.CancelledError:
                async with self._lock:
                    self._drop_waiter(key, fut)
                raise
            woken = True

    async def delay(self, key, seconds):
        if seconds <= 0:
            return
        async with self._lock:
            until = time.monotonic() + seconds
            current = self._delay_until.get(key, 0)
            if until > current:
                self._delay_until[key] = until
                logger.info("device login delayed key=%s seconds=%s", key, seconds)

    async def release(self, key):
        async with self._lock:
            current = self._inflight.get(key, 0)
            if current > 0:
                self._inflight[key] = current - 1
            self._wake_next(key)


_login_burst = _LoginBurst()


async def delay_login_burst(key, seconds):
    await _login_burst.delay(key, seconds)


@dataclass(slots=True)
class DeviceAuthState:
    pending: object = None
    poll_task: object = None
    reply_to: object = None
    extra: dict = field(default_factory=dict)
    guard: asyncio.Lock = field(default_factory=lambda: BoundedLock(where="device auth"))


class PrototypeDeviceAuth:
    def _init_device_auth(self):
        self._auth_states = {}
        self._auth_states_guard = BoundedLock(where="device auth states")

    async def _get_auth_state(self, acct_id):
        async with self._auth_states_guard:
            state = self._auth_states.get(acct_id)
            if state is None:
                state = DeviceAuthState()
                self._auth_states[acct_id] = state
            return state

    async def _await_cancelled_task(self, task):
        if task is None or task.done():
            return
        task.cancel()
        try:
            await wait(task, process_stop_timeout_s(), "device auth poll")
        except asyncio.CancelledError:
            logger.info("device auth poll cancelled")

    def _reset_auth_state(self, state):
        old_task = state.poll_task
        state.poll_task = None
        state.pending = None
        state.reply_to = None
        state.extra.clear()
        return old_task

    async def _cancel_device_auth(self, *, acct_id=None):
        if acct_id is None:
            async with self._auth_states_guard:
                states = list(self._auth_states.values())
        else:
            states = [await self._get_auth_state(acct_id)]
        for state in states:
            async with state.guard:
                old_task = self._reset_auth_state(state)
            await self._await_cancelled_task(old_task)

    def _device_auth_in_progress(self, state):
        task = state.poll_task
        return task is not None and not task.done()

    def _same_login_still_valid(self, state, name):
        if state.extra.get("login_name") != name:
            return False
        if state.pending is None or not self._device_auth_in_progress(state):
            return False
        expires_at = state.extra.get("expires_at", 0)
        if expires_at <= 0:
            return True
        return time.monotonic() < expires_at

    def _login_device_burst(self, key):
        server = self.app["config"].server
        if key == "gpt":
            return server.login_device_burst_gpt
        return server.login_device_burst_grok

    async def _run_device_auth(
        self,
        *,
        acct_id,
        chat_id="",
        reply_to=None,
        platform="",
        chat_type="",
        name,
        begin,
        poll,
        on_success,
        start_message,
        errors=(OSError, RuntimeError, TypeError, ValueError),
        extra=None,
        burst_key="",
    ):
        state = await self._get_auth_state(acct_id)
        async with state.guard:
            if self._same_login_still_valid(state, name):
                logger.info("device login reused name=%s acct_id=%s", name, acct_id)
                return start_message(state.pending)
            old_task = self._reset_auth_state(state)
        start_deadline = None
        if burst_key:
            start_deadline = time.monotonic() + values.login_start_wait_seconds
        await self._await_cancelled_task(old_task)
        acquired = False
        try:
            if burst_key:
                await _login_burst.acquire(burst_key, self._login_device_burst(burst_key), start_deadline)
                acquired = True
                remaining = start_deadline - time.monotonic()
                if remaining <= 0:
                    raise LoginBurstBusy()
                pending = await wait(begin(), remaining, "%s device login" % name)
            else:
                pending = await begin()
        except LoginBurstBusy as exc:
            logger.info("device login start timed out key=%s acct_id=%s", burst_key, acct_id)
            return "%s OAuth login could not start: %s" % (name, exc)
        except DeadlineExceeded:
            logger.info("device login start timed out key=%s acct_id=%s", burst_key, acct_id)
            return "%s OAuth login could not start: device login is busy, try again" % name
        except errors as e:
            logger.error("%s device OAuth login start failed acct_id=%s error=%s", name, acct_id, e)
            return "%s OAuth login could not start: %s" % (name, e)
        finally:
            if acquired:
                await _login_burst.release(burst_key)
        expires_in = _pending_expires_in(pending)
        async with state.guard:
            state.pending = pending
            state.reply_to = reply_to
            if extra:
                state.extra.update(extra)
            state.extra["login_name"] = name
            if expires_in > 0:
                state.extra["expires_at"] = time.monotonic() + expires_in
            state.poll_task = asyncio.create_task(
                self._poll_device_auth(
                    acct_id=acct_id,
                    chat_id=chat_id,
                    pending=pending,
                    reply_to=reply_to,
                    platform=platform,
                    chat_type=chat_type,
                    name=name,
                    poll=poll,
                    on_success=on_success,
                    errors=errors,
                )
            )
        return start_message(pending)

    async def _poll_device_auth(
        self,
        *,
        acct_id,
        chat_id,
        pending,
        reply_to,
        platform,
        chat_type,
        name,
        poll,
        on_success,
        errors,
    ):
        try:
            result = await poll(pending)
        except asyncio.CancelledError:
            raise
        except errors as e:
            logger.error("%s device OAuth poll failed acct_id=%s error=%s", name, acct_id, e)
            state = await self._get_auth_state(acct_id)
            async with state.guard:
                if state.pending is pending:
                    self._reset_auth_state(state)
            if chat_id:
                await self.send_outbound(
                    text="%s OAuth failed: %s\nSend %s to try again." % (name, e, copy_span("/login")),
                    chat_id=chat_id,
                    acct_id=acct_id,
                    reply_to=reply_to,
                    platform=platform,
                    chat_type=chat_type)
            return

        state = await self._get_auth_state(acct_id)
        async with state.guard:
            if state.pending is not pending:
                return
            self._reset_auth_state(state)
        await on_success(result)


def _pending_expires_in(pending):
    if type(pending) is dict:
        value = pending.get("expires_in", 0)
        if type(value) is not int or value <= 0:
            return 0
        return value
    return pending.expires_in


def format_device_login_start(*, title, verification_uri, user_code, verification_uri_complete="", commands="/help · /login · /logout · /settings · /key"):
    lines = [title]
    uri = (verification_uri or "").strip()
    code = copy_span(user_code)
    complete = (verification_uri_complete or "").strip()
    if uri:
        lines.append("Open this link on any device:")
        lines.append(uri)
    if code:
        lines.append("enter code:")
        lines.append(code)
    if complete and complete != uri:
        lines.append("Or open:")
        lines.append(complete)
    lines.extend(
        [
            "",
            "Waiting for authorization...",
            "Commands: %s" % copy_commands(commands),
            "Or send %s <api_key> as a message." % copy_span("/key"),
            CONFIG_POLICY_HINT,
            SECRET_DELETE_HINT,
        ]
    )
    return "\n".join(lines)


def local_llm_auth_reply(product, *, logout, base_url, provider, model):
    if logout:
        return "%s local LLM uses an API key. There is no cloud session to sign out of." % product
    return (
        "%s is using a local LLM at %s (provider %s, model %s). No cloud login is required."
        % (product, base_url or "local LLM", provider, model)
    )
