from dataclasses import dataclass
import asyncio

from station import logger
from station.prototypes.boundary import ext_int, ext_str
from station.prototypes.bridge_worker import PrototypeBridgeWorker
from station.prototypes.chat_history import list_started_chats, load_session_id, save_session_id
from station.prototypes.transcript import TurnTranscript, turn_reply_to
from station.timeouts import turn_timeout_s, wait

@dataclass(slots=True)
class PendingTurnMessage:
    parts: list
    reply_with_voice: bool = False
    reply_to: str = ""

class OpenCodeWorker(PrototypeBridgeWorker):
    def _bridge_worker_error_text(self, error):
        return "OpenCode bridge error: %s" % error

    async def _each_saved_session(self):
        for chat in list_started_chats(self.storage_dir):
            acct_id = chat.get("acct_id") or ""
            chat_id = chat.get("chat_id") or ""
            session_id = load_session_id(self.storage_dir, acct_id, chat_id)
            if acct_id and chat_id and session_id:
                yield acct_id, chat_id, session_id

    async def _halt_sessions(self):
        gateway = self._gateway
        if gateway is None:
            return
        async for acct_id, chat_id, session_id in self._each_saved_session():
            try:
                await gateway.session_abort(session_id)
            except Exception as e:
                logger.error(
                    "OpenCode halt failed model_id=%s acct_id=%s chat_id=%s error=%s",
                    self.model_id,
                    acct_id,
                    chat_id,
                    e,
                    exc_info=e,
                )

    async def _resume_sessions(self):
        gateway = self._gateway
        if gateway is None:
            return
        async for acct_id, chat_id, session_id in self._each_saved_session():
            try:
                info = await gateway.session_get(session_id)
            except Exception as e:
                logger.error(
                    "OpenCode resume on restore failed model_id=%s acct_id=%s chat_id=%s error=%s",
                    self.model_id,
                    acct_id,
                    chat_id,
                    e,
                    exc_info=e,
                )
                continue
            if info is None:
                continue
            state = await self._get_chat_state(acct_id=acct_id, chat_id=chat_id)
            state.session_id = session_id
            gateway.bind_session(session_id=session_id, acct_id=acct_id, chat_id=chat_id)

    async def _enqueue_parts(self, *, parts, chat_id, acct_id, platform="", chat_type="", reply_with_voice=False, reply_to=""):
        state = await self._get_chat_state(acct_id=acct_id, chat_id=chat_id)
        gateway = await self._ensure_gateway()
        await self._enqueue_pending(
            state=state,
            gateway=gateway,
            chat_id=chat_id,
            acct_id=acct_id,
            item=PendingTurnMessage(parts=parts, reply_with_voice=reply_with_voice, reply_to=turn_reply_to(reply_to)),
            platform=platform,
            chat_type=chat_type,
        )

    async def _bridge_worker_loop(self, *, gateway, state, chat_id, acct_id):
        while True:
            batched = await self._pop_batched_turn(state=state)
            if batched is None:
                return
            parts, reply_with_voice, reply_to = batched

            await self._ensure_chat_session(gateway=gateway, state=state, acct_id=acct_id, chat_id=chat_id)

            state.busy = True
            transcript = TurnTranscript(
                self,
                chat_id=chat_id,
                acct_id=acct_id,
                platform=state.platform,
                chat_type=state.chat_type,
            )
            prompt_task = asyncio.create_task(gateway.prompt_async(session_id=state.session_id, parts=parts))
            try:
                async with self.typing_while(chat_id=chat_id, acct_id=acct_id):
                    reply = await self._drain_session_events(gateway=gateway, state=state, transcript=transcript)
                    await gateway.maybe_compact_session(state.session_id)
            finally:
                if prompt_task.done():
                    await prompt_task
                state.busy = False

            if reply:
                await self._deliver_turn_reply(
                    text=reply,
                    include_voice=reply_with_voice,
                    chat_id=chat_id,
                    acct_id=acct_id,
                    platform=state.platform,
                    chat_type=state.chat_type,
                    reply_to=reply_to,
                )

    async def _pop_batched_turn(self, *, state):
        def merge_many(messages):
            merged = []
            reply_with_voice = False
            reply_to = ""
            for index, message in enumerate(messages, start=1):
                reply_with_voice = reply_with_voice or message.reply_with_voice
                if not reply_to and message.reply_to:
                    reply_to = message.reply_to
                for item in message.parts:
                    copied = dict(item)
                    if copied.get("type") == "text":
                        copied["text"] = self._queued_followup_label(index, copied["text"]).strip()
                    merged.append(copied)
            return merged, reply_with_voice, reply_to

        return await self._pop_batched_items(
            state=state,
            merge_one=lambda message: (list(message.parts), message.reply_with_voice, message.reply_to),
            merge_many=merge_many,
        )

    async def _interrupt_backend(self, *, session_id, chat_id, acct_id):
        gateway = self._gateway
        if gateway is None or not session_id:
            return
        try:
            await gateway.session_abort(session_id)
        except Exception as exc:
            logger.error(
                "OpenCode abort on stop failed model_id=%s acct_id=%s chat_id=%s error=%s",
                self.model_id,
                acct_id,
                chat_id,
                exc,
                exc_info=exc,
            )

    async def _drop_backend_session(self, *, session_id, chat_id, acct_id):
        gateway = self._gateway
        if gateway is None or not session_id:
            return
        await self._interrupt_backend(session_id=session_id, chat_id=chat_id, acct_id=acct_id)
        gateway.unbind_session(session_id)

    async def _ensure_chat_session(self, *, gateway, state, acct_id, chat_id):
        if state.session_id:
            gateway.bind_session(session_id=state.session_id, acct_id=acct_id, chat_id=chat_id)
            return state.session_id
        stored = load_session_id(self.storage_dir, acct_id, chat_id)
        if stored:
            info = await gateway.session_get(stored)
            if info is not None:
                state.session_id = stored
                gateway.bind_session(session_id=stored, acct_id=acct_id, chat_id=chat_id)
                return stored
        session_id = await gateway.session_create(title="station:%s:%s" % (acct_id, chat_id))
        state.session_id = session_id
        save_session_id(self.storage_dir, acct_id, chat_id, session_id)
        gateway.bind_session(session_id=session_id, acct_id=acct_id, chat_id=chat_id)
        return session_id

    async def _drain_session_events(self, *, gateway, state, transcript):
        if not state.session_id:
            return ""

        queue = gateway.session_queue(state.session_id)
        text_parts = {}
        text_order = []
        extra_lines = []
        user_message_ids = set()
        part_message_ids = {}
        tool_names = {}

        while True:
            event = await wait(queue.get(), turn_timeout_s(), "opencode session events")
            fatal = self._fatal_retry_message(event)
            if fatal is not None:
                logger.error("OpenCode fatal retry session_id=%s error=%s", state.session_id, fatal)
                await gateway.session_abort(state.session_id)
                await self._discard_until_idle(queue)
                extra_lines.append("OpenCode error: %s" % fatal)
                await transcript.flush_thinking()
                return self._join_reply(text_parts, text_order, extra_lines, user_message_ids, part_message_ids) or "OpenCode error"
            await self._note_opencode_event(transcript, event, tool_names)
            reply = self._consume_event(
                event=event,
                text_parts=text_parts,
                text_order=text_order,
                extra_lines=extra_lines,
                user_message_ids=user_message_ids,
                part_message_ids=part_message_ids,
            )
            if reply is not None:
                await transcript.flush_thinking()
                return reply

    async def _note_opencode_event(self, transcript, event, tool_names):
        if not transcript.enabled:
            return
        payload = event.payload if isinstance(event.payload, dict) else {}
        if event.type == "session.reasoning.delta":
            delta = payload.get("delta") or ""
            if isinstance(delta, str) and delta:
                transcript.note_thinking(delta)
            return
        if event.type == "session.reasoning.ended":
            text = payload.get("text") or ""
            part_id = payload.get("assistantMessageID") or "reasoning"
            if isinstance(text, str) and text:
                transcript.replace_thinking(str(part_id), text)
            return
        tool_id = payload.get("id") if isinstance(payload.get("id"), str) else ""
        if event.type == "session.tool.input.started":
            name = payload.get("name") if isinstance(payload.get("name"), str) and payload.get("name").strip() else "tool"
            if tool_id:
                tool_names[tool_id] = name
            return
        if event.type == "session.tool.called":
            name = tool_names.get(tool_id) or "tool"
            detail = payload.get("input")
            if detail in (None, "", {}):
                detail = ""
            await transcript.tool_call(name, detail, call_id=tool_id)
            return
        if event.type == "session.tool.success":
            name = tool_names.get(tool_id) or "tool"
            await transcript.tool_result(name, self._tool_content_text(payload.get("content")), call_id=tool_id)
            return
        if event.type == "session.tool.failed":
            name = tool_names.get(tool_id) or "tool"
            await transcript.tool_result(
                name,
                self._format_opencode_error(payload.get("error")),
                call_id=tool_id,
                error=True,
            )

    def _tool_content_text(self, content):
        if type(content) is str:
            return content
        if type(content) is not list:
            return ""
        parts = []
        for item in content:
            if type(item) is not dict:
                continue
            if item.get("type") == "text" and type(item.get("text")) is str and item["text"]:
                parts.append(item["text"])
            elif item.get("type") == "file":
                name = item.get("name") or item.get("uri") or "file"
                parts.append(name if type(name) is str else "file")
        return "\n".join(parts)

    def _fatal_retry_message(self, event):
        if event.type != "session.retry.scheduled":
            return None
        error = event.payload.get("error")
        if error is None:
            return None
        message = self._format_opencode_error(error)
        lowered = message.lower()
        for marker in (
            "cannot connect",
            "unable to connect",
            "socket",
            "econn",
            "ehostunreach",
            "fetch failed",
            "timed out",
            "timeout",
            "enotfound",
            "network",
            "closed unexpectedly",
            "other side closed",
        ):
            if marker in lowered:
                return message
        return None

    async def _discard_until_idle(self, queue):
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 5
        while loop.time() < deadline:
            timeout = deadline - loop.time()
            if timeout <= 0:
                return
            try:
                event = await asyncio.wait_for(queue.get(), timeout=timeout)
            except asyncio.TimeoutError:
                return
            if event.type in {"session.execution.succeeded", "session.execution.failed", "session.execution.interrupted"}:
                return

    def _consume_event(self, *, event, text_parts, text_order, extra_lines, user_message_ids, part_message_ids):

        event_type = event.type
        payload = event.payload

        if event_type == "session.text.delta":
            message_id = ext_str("session.text.delta assistantMessageID", payload.get("assistantMessageID"))
            delta = ext_str("session.text.delta delta", payload.get("delta"), strip=False)
            if message_id and delta:
                if message_id not in text_parts:
                    text_parts[message_id] = ""
                    text_order.append(message_id)
                text_parts[message_id] += delta
            return None

        if event_type == "session.text.ended":
            message_id = ext_str("session.text.ended assistantMessageID", payload.get("assistantMessageID"))
            text = ext_str("session.text.ended text", payload.get("text"), strip=False)
            if message_id and text:
                if message_id not in text_parts:
                    text_order.append(message_id)
                text_parts[message_id] = text
            return None

        if event_type == "session.execution.failed":
            extra_lines.append("OpenCode error: %s" % self._format_opencode_error(payload.get("error")))
            return self._join_reply(text_parts, text_order, extra_lines, user_message_ids, part_message_ids)

        if event_type in {"session.execution.succeeded", "session.execution.interrupted"}:
            return (
                self._join_reply(text_parts, text_order, extra_lines, user_message_ids, part_message_ids)
                or "OpenCode turn finished."
            )

        return None

    def _format_opencode_error(self, error):

        if error is None:
            return "OpenCode error"
        if type(error) is dict:
            kind = ext_str("opencode error type", error.get("type"))
            message = ext_str("opencode error message", error.get("message"))
            pieces = [piece for piece in (kind, message) if piece]
            status = error.get("status")
            if status is not None:
                status = ext_int("opencode error status", status)
                pieces.append("status=%s" % status)
            response = error.get("response")
            if type(response) is dict:
                body = response.get("body")
                if body not in (None, ""):
                    pieces.append("body=%s" % body)
            if pieces:
                return " | ".join(pieces)
            return "OpenCode error"
        return ext_str("opencode error", error) or "OpenCode error"

    def _join_reply(self, text_parts, text_order, extra_lines, user_message_ids, part_message_ids):
        parts = []
        for part_id in text_order:
            message_id = part_message_ids.get(part_id, "")
            if message_id and message_id in user_message_ids:
                continue
            text = text_parts.get(part_id, "").strip()
            if text:
                parts.append(text)
        for line in extra_lines:
            cleaned = line.strip()
            if cleaned:
                parts.append(cleaned)
        return "\n\n".join(parts).strip()
