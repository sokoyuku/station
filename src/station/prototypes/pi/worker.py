from dataclasses import dataclass, field

from station import logger
from station.prototypes.boundary import ext_dict, ext_str
from station.prototypes.bridge_worker import PrototypeBridgeWorker
from station.prototypes.chat_history import list_started_chats
from station.prototypes.transcript import TurnTranscript, turn_reply_to
from station.timeouts import turn_timeout_s, wait

@dataclass(slots=True)
class PendingTurnMessage:
    message: str
    images: list = field(default_factory=list)
    reply_with_voice: bool = False
    reply_to: str = ""

class PiWorker(PrototypeBridgeWorker):
    def _bridge_worker_error_text(self, error):
        return "Pi bridge error: %s" % error

    async def _resume_sessions(self):
        gateway = self._gateway
        if gateway is None:
            return
        for chat in list_started_chats(self.storage_dir):
            acct_id = chat.get("acct_id") or ""
            chat_id = chat.get("chat_id") or ""
            if not acct_id or not chat_id:
                continue
            try:
                await gateway.ensure_chat(acct_id=acct_id, chat_id=chat_id)
            except Exception as e:
                logger.error(
                    "Pi resume on restore failed model_id=%s acct_id=%s chat_id=%s error=%s",
                    self.model_id,
                    acct_id,
                    chat_id,
                    e,
                    exc_info=e,
                )

    async def _interrupt_backend(self, *, session_id, chat_id, acct_id):
        gateway = self._gateway
        if gateway is None:
            return
        await gateway.kill_chat(acct_id=acct_id, chat_id=chat_id)

    async def _drop_backend_session(self, *, session_id, chat_id, acct_id):
        gateway = self._gateway
        if gateway is None:
            return
        await gateway.drop_chat(acct_id=acct_id, chat_id=chat_id)

    async def _enqueue_turn(self, *, message, images, chat_id, acct_id, platform="", chat_type="", reply_with_voice=False, reply_to=""):
        state = await self._get_chat_state(acct_id=acct_id, chat_id=chat_id)
        gateway = await self._ensure_gateway()

        async with state.guard:
            self._touch_chat_meta(state, platform=platform, chat_type=chat_type)
            busy = state.busy

        if busy:
            rpc = gateway.get_chat(acct_id=acct_id, chat_id=chat_id)
            if rpc is not None:
                try:
                    if images:
                        await rpc.prompt(message, images=images, streaming_behavior="steer")
                    else:
                        await rpc.steer(message)
                except Exception as exc:
                    logger.error(
                        "Pi steer failed model_id=%s acct_id=%s chat_id=%s error=%s",
                        self.model_id,
                        acct_id,
                        chat_id,
                        exc,
                        exc_info=exc,
                    )
                    raise
                else:
                    return

        await self._enqueue_pending(
            state=state,
            gateway=gateway,
            chat_id=chat_id,
            acct_id=acct_id,
            item=PendingTurnMessage(
                message=message,
                images=list(images or []),
                reply_with_voice=reply_with_voice,
                reply_to=turn_reply_to(reply_to),
            ),
            platform=platform,
            chat_type=chat_type,
        )

    async def _bridge_worker_loop(self, *, gateway, state, chat_id, acct_id):
        while True:
            payload = await self._pop_batched_turn(state=state)
            if payload is None:
                return

            message, images, reply_with_voice, reply_to = payload
            rpc = await gateway.ensure_chat(acct_id=acct_id, chat_id=chat_id)
            state.busy = True
            transcript = TurnTranscript(
                self,
                chat_id=chat_id,
                acct_id=acct_id,
                platform=state.platform,
                chat_type=state.chat_type,
            )
            try:
                async with self.typing_while(chat_id=chat_id, acct_id=acct_id):
                    await rpc.prompt(message, images=images or None)
                    reply = await self._drain_events(rpc=rpc, transcript=transcript)
            finally:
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
            text_parts = []
            images = []
            reply_with_voice = False
            reply_to = ""
            for index, item in enumerate(messages, start=1):
                text_parts.append(self._queued_followup_label(index, item.message))
                images.extend(item.images)
                reply_with_voice = reply_with_voice or item.reply_with_voice
                if not reply_to and item.reply_to:
                    reply_to = item.reply_to
            return "\n\n".join(text_parts), images, reply_with_voice, reply_to

        return await self._pop_batched_items(
            state=state,
            merge_one=lambda message: (message.message, list(message.images), message.reply_with_voice, message.reply_to),
            merge_many=merge_many,
        )

    async def _drain_events(self, *, rpc, transcript):
        queue = rpc.event_queue()
        extra_lines = []

        while True:
            event = ext_dict("pi event", await wait(queue.get(), turn_timeout_s(), "pi events"))
            event_type = ext_str("pi event.type", event.get("type"))
            if event_type != "agent_settled":
                await self._note_pi_event(transcript, event)
            if event_type == "extension_error":
                err = event.get("error")
                if err is None:
                    err = event.get("message")
                if err is None:
                    err = "extension error"
                else:
                    err = ext_str("pi extension error", err)
                extra_lines.append("Pi extension error: %s" % err)
                continue
            if event_type != "agent_settled":
                continue
            await transcript.flush_thinking()
            try:
                fallback = await rpc.get_last_assistant_text()
            except (OSError, RuntimeError, TypeError, ValueError):
                fallback = ""
            parts = [fallback.strip()] if fallback and fallback.strip() else []
            parts.extend(line for line in extra_lines if line and line.strip())
            return "\n\n".join(parts).strip() or "Pi turn finished."

    async def _note_pi_event(self, transcript, event):
        if not transcript.enabled:
            return
        event_type = event.get("type") or ""
        if event_type == "tool_execution_start":
            await transcript.tool_call(
                event.get("toolName") or "tool",
                event.get("args"),
                call_id=_pi_call_id(event),
            )
            return
        if event_type == "tool_execution_end":
            await transcript.tool_result(
                event.get("toolName") or "tool",
                event.get("result"),
                call_id=_pi_call_id(event),
                error=bool(event.get("isError")),
            )
            return
        if event_type != "message_update":
            return
        assistant = event.get("assistantMessageEvent")
        if not isinstance(assistant, dict):
            return
        kind = assistant.get("type") or ""
        if kind in {"thinking_delta", "thinking_start", "thinking_end", "thinking_complete"}:
            delta = assistant.get("delta") or assistant.get("thinking") or assistant.get("text") or ""
            if isinstance(delta, str):
                transcript.note_thinking(delta)
            return
        if kind not in {"toolcall_start", "toolcall_end", "tool_call_start", "tool_call_end"}:
            return
        tool = assistant.get("toolCall") if isinstance(assistant.get("toolCall"), dict) else assistant
        name = tool.get("name") or tool.get("toolName") or "tool"
        call_id = tool.get("id") or tool.get("toolCallId") or ""
        call_id = call_id if isinstance(call_id, str) else str(call_id or "")
        await transcript.tool_call(name, tool.get("arguments") or tool.get("args") or "", call_id=call_id)


def _pi_call_id(event):
    call_id = event.get("toolCallId") or event.get("tool_call_id") or ""
    if isinstance(call_id, str):
        return call_id
    return str(call_id or "")
