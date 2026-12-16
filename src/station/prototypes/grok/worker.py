from dataclasses import dataclass, field

from station import logger
from station.prototypes.boundary import ext_str
from station.prototypes.bridge_worker import PrototypeBridgeWorker
from station.prototypes.chat_history import list_started_chats, load_session_record, save_session_id
from station.prototypes.transcript import TurnTranscript, turn_reply_to

from .client import GrokAuthRequired, GrokRpcError, prompt_blocks, stop_reply


@dataclass(slots=True)
class PendingTurnMessage:
    message: str
    image_paths: list = field(default_factory=list)
    reply_with_voice: bool = False
    reply_to: str = ""


class GrokWorker(PrototypeBridgeWorker):
    def _bridge_worker_error_text(self, error):
        return "Grok bridge error: %s" % error

    async def _halt_sessions(self):
        gateway = self._gateway
        if gateway is None:
            return
        settings = self._build_settings()
        for chat in list_started_chats(self.storage_dir):
            acct_id = chat.get("acct_id") or ""
            chat_id = chat.get("chat_id") or ""
            session_id = self._load_session_id(acct_id=acct_id, chat_id=chat_id, workspace=settings.workspace_dir)
            if not session_id:
                continue
            try:
                await gateway.cancel(session_id)
            except Exception as exc:
                logger.error(
                    "Grok halt failed model_id=%s acct_id=%s chat_id=%s session_id=%s error=%s",
                    self.model_id,
                    acct_id,
                    chat_id,
                    session_id,
                    exc,
                    exc_info=exc,
                )

    async def _enqueue_turn(self, *, message, image_paths, chat_id, acct_id, platform="", chat_type="", reply_with_voice=False, reply_to=""):
        state = await self._get_chat_state(acct_id=acct_id, chat_id=chat_id)
        gateway = await self._ensure_gateway()
        await self._enqueue_pending(
            state=state,
            gateway=gateway,
            chat_id=chat_id,
            acct_id=acct_id,
            item=PendingTurnMessage(
                message=message,
                image_paths=list(image_paths or []),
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

            message, image_paths, reply_with_voice, reply_to = payload
            state.busy = True
            transcript = self._turn_transcript(state=state, chat_id=chat_id, acct_id=acct_id)
            try:
                async with self.typing_while(chat_id=chat_id, acct_id=acct_id):
                    reply = await self._run_turn(
                        gateway=gateway,
                        state=state,
                        chat_id=chat_id,
                        acct_id=acct_id,
                        message=message,
                        image_paths=image_paths,
                        transcript=transcript,
                    )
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
            image_paths = []
            reply_with_voice = False
            reply_to = ""
            for index, item in enumerate(messages, start=1):
                text_parts.append(self._queued_followup_label(index, item.message))
                image_paths.extend(item.image_paths)
                reply_with_voice = reply_with_voice or item.reply_with_voice
                if not reply_to and item.reply_to:
                    reply_to = item.reply_to
            return "\n\n".join(text_parts), image_paths, reply_with_voice, reply_to

        return await self._pop_batched_items(
            state=state,
            merge_one=lambda message: (message.message, list(message.image_paths), message.reply_with_voice, message.reply_to),
            merge_many=merge_many,
        )

    def _turn_transcript(self, *, state, chat_id, acct_id):
        return TurnTranscript(
            self,
            chat_id=chat_id,
            acct_id=acct_id,
            platform=state.platform,
            chat_type=state.chat_type,
        )

    async def _run_turn(self, *, gateway, state, chat_id, acct_id, message, image_paths, transcript):
        settings = self._build_settings()
        try:
            session_id = await self._ensure_session(
                gateway=gateway,
                state=state,
                settings=settings,
                chat_id=chat_id,
                acct_id=acct_id,
            )
            blocks = prompt_blocks(text=message, image_paths=image_paths)
            parts = []

            async def on_update(update):
                if update.get("sessionUpdate") == "agent_message_chunk":
                    content = update.get("content") if isinstance(update.get("content"), dict) else {}
                    text = content.get("text") if isinstance(content.get("text"), str) else ""
                    if text:
                        parts.append(text)
                await self._note_update(transcript, update)

            result = await gateway.prompt(session_id, blocks, on_update)
            await transcript.flush_thinking()
            return stop_reply(result, "".join(parts))
        except GrokAuthRequired as exc:
            return str(exc)
        except GrokRpcError as exc:
            logger.error(
                "GrokRpcError model_id=%s acct_id=%s chat_id=%s error=%s",
                self.model_id,
                acct_id,
                chat_id,
                exc,
            )
            return self._bridge_worker_error_text(exc)

    async def _note_update(self, transcript, update):
        if not transcript.enabled:
            return
        kind = update.get("sessionUpdate") or ""
        if kind == "agent_message_chunk":
            return
        if kind == "agent_thought_chunk":
            content = update.get("content") if isinstance(update.get("content"), dict) else {}
            text = content.get("text") if isinstance(content.get("text"), str) else ""
            if text:
                await transcript.thinking(text)
            return
        if kind not in {"tool_call", "tool_call_update"}:
            return
        name = update.get("title") or update.get("kind") or "tool"
        if not isinstance(name, str) or not name.strip():
            name = "tool"
        call_id = update.get("toolCallId") if isinstance(update.get("toolCallId"), str) else ""
        status = update.get("status") if isinstance(update.get("status"), str) else ""
        if kind == "tool_call" and status not in {"completed", "failed"}:
            await transcript.tool_call(name, update.get("rawInput"), call_id=call_id)
            return
        if status in {"completed", "failed"}:
            await transcript.tool_result(
                name,
                update.get("rawOutput") or update.get("content") or "",
                call_id=call_id,
                error=status == "failed",
            )

    async def _ensure_session(self, *, gateway, state, settings, chat_id, acct_id):
        session_id = state.session_id or self._load_session_id(
            acct_id=acct_id,
            chat_id=chat_id,
            workspace=settings.workspace_dir,
        )
        opened = await gateway.open_session(session_id, settings.workspace_dir)
        state.session_id = opened
        self._save_session_id(
            acct_id=acct_id,
            chat_id=chat_id,
            session_id=opened,
            workspace=settings.workspace_dir,
        )
        return opened

    def _load_session_id(self, *, acct_id, chat_id, workspace):
        record = load_session_record(self.storage_dir, acct_id, chat_id)
        session_id = ext_str("chat session_id", record.get("session_id"))
        stored_workspace = ext_str("chat workspace", record.get("workspace"))
        if not session_id or stored_workspace != workspace:
            return ""
        return session_id

    def _save_session_id(self, *, acct_id, chat_id, session_id, workspace):
        save_session_id(self.storage_dir, acct_id, chat_id, session_id, workspace=workspace)

    async def _interrupt_backend(self, *, session_id, chat_id, acct_id):
        gateway = self._gateway
        if gateway is None:
            return
        target = session_id
        if not target:
            state = await self._get_chat_state(acct_id=acct_id, chat_id=chat_id)
            target = state.session_id
        if not target:
            return
        try:
            await gateway.cancel(target)
        except Exception as exc:
            logger.error(
                "unexpected where=grok_session_stop model_id=%s acct_id=%s chat_id=%s error=%s",
                self.model_id,
                acct_id,
                chat_id,
                exc,
                exc_info=exc,
            )

    async def _drop_backend_session(self, *, session_id, chat_id, acct_id):
        await self._interrupt_backend(session_id=session_id, chat_id=chat_id, acct_id=acct_id)
