import json

import aiohttp

from station import logger
from station.runtime import values
from station.errors import ExternalError
from station.prototypes.chat_history import load_messages, new_message_id, remember_chat_route, save_messages
from station.prototypes.prototype import Prototype
from station.timeouts import http_timeout

from .budget import (
    GLOBAL_ACCT,
    Gate,
    blank_delta,
    held_micros,
    held_search_micros,
    refuse_text,
    search_open,
    slow_text,
    text_tokens,
    utc_day,
)
from .client import keep_hold, message_text, web_search_calls
from .config import LiaSettings

SYSTEM_PLAIN = "You are Lia, a free public assistant. Answer in a short message."
SYSTEM_SEARCH = (
    "You are Lia, a free public assistant. Answer in a short message. "
    "Use web_search when the user needs information from the live web. "
    "Call it at most %d times for this message."
)
FAIL_TEXT = "Lia could not answer."
LATER_TEXT = "Lia could not answer. Try again later."
BUSY_TEXT = "Lia is busy. Try again in a moment."
NO_REPLY = "Lia had no reply."


class LiaPrototype(Prototype):
    async def start(self):
        self._settings = self._build_settings()
        settings = self._settings
        logger.info(
            "lia limits model=%s chat_cap=%s per_user_micros=%s per_user_messages=%s global_searches=%s per_user_searches=%s",
            settings.model,
            settings.chat_cap,
            settings.per_user_micros,
            settings.per_user_messages,
            settings.global_searches,
            settings.per_user_searches,
        )
        return await super().start()

    def _build_settings(self, model_settings=None):
        from station.config.config import load_optional_toml, merge_nested

        raw = dict(self.prototype_config.config or {})
        secret_file = self.secret_file or self.prototype_config.secret_file
        if secret_file:
            raw = merge_nested(raw, load_optional_toml(secret_file, "prototype secret file", secret=True))
        if model_settings:
            raw = merge_nested(raw, model_settings)
        return LiaSettings.from_data(raw)

    def _gate(self, settings):
        gates = self.app.setdefault("lia_gates", {})
        gate = gates.get(self.prototype_id)
        if gate is None:
            gate = Gate(settings)
            gates[self.prototype_id] = gate
        return gate

    async def _say(self, ctx, text):
        if not ctx.chat_id or not text:
            return
        await self.send_outbound(
            text=text,
            chat_id=ctx.chat_id,
            acct_id=ctx.acct_id,
            reply_to=ctx.reply_to,
            platform=ctx.platform,
            chat_type=ctx.chat_type,
        )

    def _kind_help_commands(self):
        return [("/usage", "Show today's usage")]

    async def _handle_kind_command(self, *, cmd, args, chat_id, acct_id, reply_to, model_settings, platform="", chat_type=""):
        if cmd != "/usage":
            return False
        settings = self._build_settings()
        if not acct_id:
            text = "This chat has no account."
        else:
            text = await self._usage_text(settings, acct_id)
        await self.send_outbound(
            text=text,
            chat_id=chat_id,
            acct_id=acct_id,
            reply_to=reply_to,
            platform=platform,
            chat_type=chat_type,
        )
        return True

    async def _usage_text(self, settings, acct_id):
        global_row, user_row = await self._db().lia_read(day=utc_day(), acct_id=acct_id)
        lines = [
            "Usage today. Resets at 00:00 UTC.",
            "Messages: %d/%d" % (user_row["messages"], settings.per_user_messages),
        ]
        if settings.search_enabled:
            lines.append("Searches: %d/%d" % (user_row["searches"], settings.per_user_searches))
            lines.append("Station searches: %d/%d" % (global_row["searches"], settings.global_searches))
        if user_row["provider_blocked"] or global_row["provider_blocked"]:
            lines.append("Paused until 00:00 UTC.")
        return "\n".join(lines)

    async def _book(self, settings, acct_id, delta, *, check):
        if not acct_id or acct_id == GLOBAL_ACCT:
            raise ExternalError("lia acct_id is required")
        return await self._db().lia_apply(
            day=utc_day(),
            acct_id=acct_id,
            delta=delta,
            caps=settings.caps() if check else None,
        )

    async def _handle_inbound_context(self, ctx):
        text = (ctx.text or "").strip()
        if not text or not ctx.chat_id:
            return
        settings = self._build_settings()
        if len(text) > settings.max_input_chars:
            text = text[:settings.max_input_chars]
        if not ctx.acct_id:
            await self._say(ctx, "This chat has no account.")
            return
        gate = self._gate(settings)
        reason = await gate.acquire(ctx.acct_id)
        if reason == "busy":
            await self._say(ctx, BUSY_TEXT)
            return
        if reason == "rate":
            await self._say(ctx, slow_text(settings))
            return
        try:
            async with self.typing_while(chat_id=ctx.chat_id, acct_id=ctx.acct_id):
                await self._turn(ctx, settings, text)
        except Exception as exc:
            logger.error("unexpected where=lia model_id=%s error=%s", self.model_id, exc, exc_info=exc)
            await self._say(ctx, FAIL_TEXT)
        finally:
            await gate.release(ctx.acct_id)

    async def _turn(self, ctx, settings, text):
        history = load_messages(self.storage_dir, ctx.acct_id, ctx.chat_id)
        global_row, user_row = await self._db().lia_read(day=utc_day(), acct_id=ctx.acct_id)
        if global_row["provider_blocked"]:
            await self._say(ctx, refuse_text("blocked"))
            return
        use_search = search_open(global_row, user_row, settings) and settings.per_message > 0
        messages = _model_messages(history, text, settings.max_messages, settings.per_message if use_search else 0)
        input_tokens = 0
        for item in messages:
            input_tokens += text_tokens(item["content"])
        first = settings.provider.chat_cost(input_tokens, settings.max_tokens)
        hold = blank_delta()
        hold["messages"] = 1
        hold["reserved_micros"] = first
        booked = await self._book(settings, ctx.acct_id, hold, check=True)
        if not booked["ok"]:
            logger.info("lia refuse model_id=%s reason=%s", self.model_id, booked["reason"])
            await self._say(ctx, refuse_text(booked["reason"]))
            return
        _append_history(
            self.storage_dir,
            ctx,
            {"role": "user", "content": text, "id": new_message_id()},
            settings.max_messages,
        )
        timeout = http_timeout(total=settings.timeout_s)
        session = aiohttp.ClientSession(timeout=timeout, headers={"User-Agent": values.user_agent})
        try:
            call = await settings.provider.chat(session, messages, use_search, timeout)
            logger.info(
                "lia chat model_id=%s status=%s reached=%s",
                self.model_id,
                call.status,
                call.reached,
            )
            if not call.offered_tools:
                use_search = False
            if not call.ok:
                await self._fail_first(ctx, settings, call, hold)
                return
            await self._settle_plain(settings, ctx.acct_id, hold, first, call.micros)
            follow = list(messages)
            done = 0
            while use_search and done < settings.per_message:
                calls = web_search_calls(call.message)
                if not calls:
                    break
                batch = await self._search_batch(ctx, settings, session, follow, calls, settings.per_message - done)
                if batch is None:
                    return
                follow.append(
                    {
                        "role": "assistant",
                        "content": message_text(call.message),
                        "tool_calls": batch["calls"],
                    }
                )
                follow.extend(batch["rows"])
                done += batch["done"]
                again = done < settings.per_message and batch["open"]
                call = await settings.provider.chat(session, follow, again, timeout)
                logger.info(
                    "lia chat model_id=%s status=%s reached=%s",
                    self.model_id,
                    call.status,
                    call.reached,
                )
                await self._settle_follow(settings, ctx.acct_id, batch["micros"], call)
                if not call.ok:
                    if call.limited:
                        await self._say(ctx, refuse_text("blocked"))
                    elif keep_hold(call):
                        await self._say(ctx, LATER_TEXT)
                    else:
                        await self._say(ctx, FAIL_TEXT)
                    return
                if not again:
                    break
            await self._finish_reply(ctx, settings, message_text(call.message))
        finally:
            await session.close()

    async def _fail_first(self, ctx, settings, call, hold):
        if keep_hold(call):
            await self._say(ctx, LATER_TEXT)
            return
        release = blank_delta()
        release["messages"] = -hold["messages"]
        release["reserved_micros"] = -hold["reserved_micros"]
        release["searches"] = -hold["searches"]
        release["reserved_search_micros"] = -hold["reserved_search_micros"]
        release["block"] = call.limited
        booked = await self._book(settings, ctx.acct_id, release, check=False)
        if call.limited:
            await self._say(ctx, refuse_text(booked["reason"]))
            return
        await self._say(ctx, FAIL_TEXT)

    async def _settle_plain(self, settings, acct_id, hold, total, actual):
        if actual is None or actual > total:
            actual = total
        delta = blank_delta()
        delta["reserved_micros"] = -hold["reserved_micros"]
        delta["settled_micros"] = actual
        delta["searches"] = -hold["searches"]
        delta["reserved_search_micros"] = -hold["reserved_search_micros"]
        await self._book(settings, acct_id, delta, check=False)

    async def _search_batch(self, ctx, settings, session, follow, calls, room):
        global_row, user_row = await self._db().lia_read(day=utc_day(), acct_id=ctx.acct_id)
        user_left = settings.per_user_searches - user_row["searches"]
        if user_left < 1 or held_micros(user_row) >= settings.per_user_micros:
            await self._say(ctx, refuse_text("user_searches"))
            return None
        if not search_open(global_row, user_row, settings):
            await self._say(ctx, refuse_text("searches"))
            return None
        global_left = settings.global_searches - global_row["searches"]
        fit = (settings.search_cap_micros - held_search_micros(global_row)) // settings.search_micros
        count = min(room, len(calls), user_left, global_left, fit)
        if count < 1:
            await self._say(ctx, refuse_text("searches"))
            return None
        batch = calls[:count]
        tokens = 0
        for item in follow:
            content = item.get("content")
            if type(content) is str:
                tokens += text_tokens(content)
        follow_micros = settings.provider.follow_cost(tokens, settings.max_tokens, count)
        reserve = blank_delta()
        reserve["searches"] = count
        reserve["reserved_search_micros"] = settings.search_micros * count
        reserve["reserved_micros"] = follow_micros
        booked = await self._book(settings, ctx.acct_id, reserve, check=True)
        if not booked["ok"]:
            logger.info("lia refuse model_id=%s reason=%s", self.model_id, booked["reason"])
            await self._say(ctx, refuse_text(booked["reason"]))
            return None
        timeout = http_timeout(total=settings.timeout_s)
        calls_out = []
        rows = []
        billed = 0
        release_n = 0
        ran = 0
        stop = ""
        seen = set()
        for index, (ident, query) in enumerate(batch):
            if not ident or ident == "search":
                ident = "search-%d" % (index + 1)
            while ident in seen:
                ident = ident + "-2"
            seen.add(ident)
            text, one_billed, limited, held = await self._run_search(settings, session, timeout, query, settings.search_limit)
            ran += 1
            if limited:
                release_n += 1
                stop = "blocked"
                break
            if held:
                billed += 1
                stop = "later"
                break
            calls_out.append(
                {
                    "id": ident,
                    "type": "function",
                    "function": {"name": "web_search", "arguments": json.dumps({"query": query})},
                }
            )
            rows.append({"role": "tool", "tool_call_id": ident, "content": text})
            if one_billed:
                billed += 1
            else:
                release_n += 1
        release_n += count - ran
        delta = blank_delta()
        delta["searches"] = -release_n
        delta["reserved_search_micros"] = -settings.search_micros * count
        delta["settled_search_micros"] = settings.search_micros * billed
        if stop == "blocked":
            delta["reserved_micros"] = -follow_micros
            delta["block"] = True
        await self._book(settings, ctx.acct_id, delta, check=False)
        if stop == "blocked":
            await self._say(ctx, refuse_text("blocked"))
            return None
        if stop == "later":
            await self._say(ctx, LATER_TEXT)
            return None
        fresh_global, fresh_user = await self._db().lia_read(day=utc_day(), acct_id=ctx.acct_id)
        return {
            "calls": calls_out,
            "rows": rows,
            "done": len(rows),
            "micros": follow_micros,
            "open": search_open(fresh_global, fresh_user, settings),
        }

    async def _run_search(self, settings, session, timeout, query, limit):
        if not query:
            return "Empty query.", False, False, False
        found = await settings.search_provider.search(session, query, limit, timeout)
        logger.info(
            "lia search model_id=%s status=%s reached=%s",
            self.model_id,
            found.status,
            found.reached,
        )
        if found.limited:
            return "", False, True, False
        if found.ok:
            return found.text, True, False, False
        if keep_hold(found):
            return "", True, False, True
        return "Search failed.", False, False, False

    async def _settle_follow(self, settings, acct_id, reserved, call):
        delta = blank_delta()
        if call.ok:
            actual = reserved if call.micros is None or call.micros > reserved else call.micros
            delta["reserved_micros"] = -reserved
            delta["settled_micros"] = actual
        elif call.limited or not keep_hold(call):
            delta["reserved_micros"] = -reserved
            delta["block"] = call.limited
        if delta["reserved_micros"] or delta["block"]:
            await self._book(settings, acct_id, delta, check=False)

    async def _finish_reply(self, ctx, settings, text):
        if not text:
            await self._say(ctx, NO_REPLY)
            return
        _append_history(
            self.storage_dir,
            ctx,
            {"role": "assistant", "content": text, "id": new_message_id()},
            settings.max_messages,
        )
        await self._say(ctx, text)


def _model_messages(history, text, limit, search_limit):
    prior = []
    for item in history:
        role = item.get("role")
        content = item.get("content")
        if role not in ("user", "assistant") or type(content) is not str or not content.strip():
            continue
        prior.append({"role": role, "content": content})
    room = limit - 1
    if room > 0:
        prior = prior[-room:]
    else:
        prior = []
    prior.append({"role": "user", "content": text})
    system = SYSTEM_SEARCH % search_limit if search_limit else SYSTEM_PLAIN
    return [{"role": "system", "content": system}] + prior


def _append_history(storage_dir, ctx, message, limit):
    history = load_messages(storage_dir, ctx.acct_id, ctx.chat_id)
    history.append(message)
    if len(history) > limit:
        history = history[-limit:]
    save_messages(storage_dir, ctx.acct_id, ctx.chat_id, history)
    remember_chat_route(
        storage_dir,
        ctx.acct_id,
        ctx.chat_id,
        platform=ctx.platform,
        chat_type=ctx.chat_type,
    )
