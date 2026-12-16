import asyncio
import json
import uuid
from dataclasses import dataclass, field
from pathlib import Path

from station import logger
from station.prototypes.boundary import ext_mapping_get, ext_result_dict, ext_str
from station.prototypes.copyfmt import copy_span
from station.prototypes.hermes.gateway_client import hermes_child_env
from station.prototypes.bridge_worker import ChatBridgeState, PrototypeBridgeWorker
from station.prototypes.chat_history import list_started_chats, load_session_id, save_session_id
from station.prototypes.outbound_files import STATION_OUTBOUND_HINT
from station.prototypes.transcript import TurnTranscript, turn_reply_to
from station.prototypes.voice import PrototypeVoice



USAGE_EXHAUSTED_REPLY = (
    "Hermes usage is not enough. Credits or subscription for this model are exhausted.\n"
    "Add credits at https://grok.com/?_s=usage or upgrade at https://grok.com/supergrok."
)


def is_usage_exhausted(*parts):
    for part in parts:
        if part is None:
            continue
        if type(part) is dict:
            reason = ext_str("failure_reason", part.get("failure_reason") or part.get("reason")).lower()
            if reason in {"billing", "usage_exhausted"} or part.get("billing"):
                return True
            text = ext_str("usage message", part.get("message") or part.get("error") or part.get("text"))
        else:
            text = ext_str("usage part", part)
        text = text.lower()
        if "credits" in text or "usage not enough" in text or "payment_required" in text or "spending-limit" in text:
            return True
    return False


@dataclass(slots=True)
class HermesChatBridgeState(ChatBridgeState):
    reply_with_voice: bool = False
    pending_request: dict | None = None
    turn_reply_to: str = ""


@dataclass(slots=True)
class PendingHermesMessage:
    raw_text: str
    combined_text: str
    attachments: list = field(default_factory=list)
    reply_with_voice: bool = False
    preserve_slash_commands: bool = False
    reply_to: str = ""


class HermesWorker(PrototypeVoice, PrototypeBridgeWorker):
    def _new_chat_state(self):
        return HermesChatBridgeState()

    def _on_bridge_worker_error(self, state):
        state.busy = False
        state.reply_with_voice = False
        state.pending_request = None

    def _bridge_worker_should_respawn(self, state):
        return state.pending_request is None and (not state.busy) and bool(state.pending_messages)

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
                await gateway.interrupt_session(session_id=session_id)
            except Exception as e:
                logger.error(
                    "Hermes halt failed model_id=%s acct_id=%s chat_id=%s error=%s",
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
                resumed = await gateway.session_resume(session_id)
            except Exception as e:
                logger.error(
                    "Hermes resume on restore failed model_id=%s acct_id=%s chat_id=%s error=%s",
                    self.model_id,
                    acct_id,
                    chat_id,
                    e,
                    exc_info=e,
                )
                continue
            if not resumed:
                continue
            state = await self._get_chat_state(acct_id=acct_id, chat_id=chat_id)
            state.session_id = resumed
            if resumed != session_id:
                save_session_id(self.storage_dir, acct_id, chat_id, resumed)

    def _bridge_worker_error_text(self, error):
        return "Hermes bridge error: %s" % error

    async def _enqueue_message(
        self,
        *,
        raw_text,
        combined_text,
        attachments,
        reply_with_voice,
        chat_id,
        acct_id,
        platform="",
        chat_type="",
        message_id=None,
        user_id="",
    ):
        state = await self._get_chat_state(acct_id=acct_id, chat_id=chat_id)
        gateway = await self._ensure_gateway()

        async with state.guard:
            self._touch_chat_meta(state, platform=platform, chat_type=chat_type)
            if state.pending_request is not None:
                await self._resolve_pending_request(
                    gateway=gateway,
                    state=state,
                    incoming_text=combined_text,
                )
                self._ensure_worker(state=state, gateway=gateway, chat_id=chat_id, acct_id=acct_id)
                return
            busy = state.busy

        await self._enqueue_pending(
            state=state,
            gateway=gateway,
            chat_id=chat_id,
            acct_id=acct_id,
            item=PendingHermesMessage(
                raw_text=raw_text,
                combined_text=combined_text,
                attachments=attachments,
                reply_with_voice=reply_with_voice,
                preserve_slash_commands=not busy,
                reply_to=turn_reply_to(message_id),
            ),
            platform=platform,
            chat_type=chat_type,
        )

    async def _bridge_worker_loop(self, *, gateway, state, chat_id, acct_id):
        while True:
            if state.pending_request is not None:
                return

            if state.busy:
                await self._drain_session_events(gateway=gateway, state=state, chat_id=chat_id, acct_id=acct_id)
                continue

            batch = await self._pop_pending_messages(state=state)
            if not batch:
                return

            await self._ensure_chat_session(gateway=gateway, state=state, acct_id=acct_id, chat_id=chat_id)

            await self._submit_batch(
                gateway=gateway,
                state=state,
                chat_id=chat_id,
                acct_id=acct_id,
                batch=batch,
            )

    async def _submit_batch(self, *, gateway, state, chat_id, acct_id, batch):
        message = batch[0] if len(batch) == 1 else None
        state.turn_reply_to = ""
        for item in batch:
            if item.reply_to:
                state.turn_reply_to = item.reply_to
                break
        if message is not None and message.preserve_slash_commands:
            cmd, _args = self._slash_command(message.raw_text)
            # Station-owned commands never become model prompts.
            if cmd and self._owns_station_command(cmd):
                return
            if cmd and cmd not in {"/login", "/logout", "/start"}:
                await self._handle_slash_command(
                    gateway=gateway,
                    state=state,
                    chat_id=chat_id,
                    acct_id=acct_id,
                    text=message.raw_text,
                )
                return

        combined_attachments = []
        for item in batch:
            combined_attachments.extend(item.attachments)

        await self._attach_attachments_to_hermes(
            gateway=gateway,
            session_id=state.session_id,
            attachments=combined_attachments,
        )
        prompt = self._build_batch_prompt_text(batch)
        state.busy = True
        state.reply_with_voice = any(item.reply_with_voice for item in batch)
        await gateway.submit_prompt(session_id=state.session_id, text=prompt)
        await self._drain_session_events(gateway=gateway, state=state, chat_id=chat_id, acct_id=acct_id)

    def _chat_session_title(self, acct_id, chat_id):
        return "station:%s:%s" % (acct_id, chat_id)

    async def _interrupt_backend(self, *, session_id, chat_id, acct_id):
        gateway = self._gateway
        if gateway is None or not session_id:
            return
        try:
            await gateway.interrupt_session(session_id=session_id)
        except Exception as exc:
            logger.error(
                "Hermes interrupt on stop failed model_id=%s acct_id=%s chat_id=%s error=%s",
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
        try:
            await gateway.interrupt_session(session_id=session_id)
        except Exception as exc:
            logger.error(
                "Hermes interrupt on restart failed model_id=%s acct_id=%s chat_id=%s error=%s",
                self.model_id,
                acct_id,
                chat_id,
                exc,
                exc_info=exc,
            )
            raise

    async def _ensure_chat_session(self, *, gateway, state, acct_id, chat_id):
        if state.session_id:
            return state.session_id
        stored = load_session_id(self.storage_dir, acct_id, chat_id)
        if stored:
            resumed = await gateway.session_resume(stored)
            if resumed:
                state.session_id = resumed
                if resumed != stored:
                    save_session_id(self.storage_dir, acct_id, chat_id, resumed)
                return resumed
        session_id = await gateway.session_create(title=self._chat_session_title(acct_id, chat_id))
        state.session_id = session_id
        save_session_id(self.storage_dir, acct_id, chat_id, session_id)
        return session_id

    def _build_batch_prompt_text(self, batch):
        text = self._merge_followup_texts(
            batch,
            text_of=lambda message: message.combined_text,
            empty="The user sent attachments without additional text.",
        )
        if any(item.attachments for item in batch):
            return ("%s\n\n%s" % (text, STATION_OUTBOUND_HINT)).strip()
        return text

    async def _attach_attachments_to_hermes(self, *, gateway, session_id, attachments):
        for attachment in attachments:
            local_path = self._attachment_str(attachment, "local_path")
            display_name = self._attachment_display_name(attachment, local_path=local_path)
            if not local_path or not Path(local_path).exists():
                continue
            try:
                if self._is_pdf_attachment(attachment, local_path=local_path):
                    await gateway.request("pdf.attach", {"session_id": session_id, "path": local_path})
                    continue
                if self._is_image_attachment(attachment, local_path=local_path):
                    if self._launch_settings().uses_local_llm():
                        await gateway.request(
                            "file.attach",
                            {"session_id": session_id, "path": local_path, "name": display_name},
                        )
                        continue
                    await gateway.request("image.attach", {"session_id": session_id, "path": local_path})
                    continue
                await gateway.request(
                    "file.attach",
                    {"session_id": session_id, "path": local_path, "name": display_name},
                )
            except (OSError, RuntimeError, TypeError, ValueError):
                logger.exception(
                    "Hermes native attachment failed model_id=%s attachment=%s",
                    self.model_id,
                    display_name,
                )

    async def _handle_slash_command(self, *, gateway, state, chat_id, acct_id, text):
        result = await gateway.request(
            "slash.exec",
            {"session_id": state.session_id, "command": text.strip()},
        )
        result = ext_result_dict("slash.exec result", result)
        await self._apply_slash_result(
            gateway=gateway,
            state=state,
            chat_id=chat_id,
            acct_id=acct_id,
            result=result,
        )

    async def _apply_slash_result(self, *, gateway, state, chat_id, acct_id, result):
        result_type = ext_mapping_get(result, "type", (str,), "").strip().lower()
        notice = ext_mapping_get(result, "notice", (str,), "").strip()
        warning = ext_mapping_get(result, "warning", (str,), "").strip()
        output = ext_mapping_get(result, "output", (str,), "").strip()
        if warning:
            await self._outbound(state=state, chat_id=chat_id, acct_id=acct_id, text=warning)
        if result_type in {"send", "skill"}:
            if notice:
                await self._outbound(state=state, chat_id=chat_id, acct_id=acct_id, text=notice)
            message = ext_mapping_get(result, "message", (str,), "").strip()
            if not message:
                return
            state.busy = True
            state.reply_with_voice = False
            await gateway.submit_prompt(session_id=state.session_id, text=message)
            await self._drain_session_events(gateway=gateway, state=state, chat_id=chat_id, acct_id=acct_id)
            return
        text_parts = [part for part in (notice, output) if part]
        if text_parts:
            await self._outbound(state=state, chat_id=chat_id, acct_id=acct_id, text="\n\n".join(text_parts))

    async def _outbound(self, *, state, chat_id, acct_id, text):
        await self.send_outbound(
            text=text,
            chat_id=chat_id,
            acct_id=acct_id,
            platform=state.platform,
            chat_type=state.chat_type)

    async def _resolve_pending_request(self, *, gateway, state, incoming_text):
        pending = state.pending_request
        req_type = pending["type"]
        request_id = pending["request_id"]
        session_id = state.session_id
        field = {"clarify.request": "answer", "secret.request": "value", "sudo.request": "password"}.get(req_type)
        if field is None:
            raise RuntimeError("Unsupported pending request type: %s" % req_type)
        method = req_type.replace(".request", ".respond")
        await gateway.respond(
            method=method,
            session_id=session_id,
            payload={"request_id": request_id, field: incoming_text},
        )
        state.pending_request = None

    def _session_reply_dest(self, *, state, chat_id, acct_id):
        return {
            "chat_id": chat_id,
            "acct_id": acct_id,
            "platform": state.platform,
            "chat_type": state.chat_type,
        }

    async def _on_session_message_complete(self, *, gateway, state, event, delta_parts, chat_id, acct_id, dest):
        if await self._notify_gateway_failure(
            event=event,
            chat_id=dest["chat_id"],
            acct_id=dest["acct_id"],
            platform=dest["platform"],
            chat_type=dest["chat_type"],
            reply_to=state.turn_reply_to,
        ):
            state.busy = False
            state.reply_with_voice = False
            return True
        text = ext_mapping_get(event.payload, "text", (str,), "").strip() or "".join(delta_parts).strip()
        if text:
            transcript = getattr(state, "turn_transcript", None)
            if transcript is not None:
                await transcript.flush_thinking()
            await self._send_reply(
                chat_id=dest["chat_id"],
                acct_id=dest["acct_id"],
                text=text,
                include_voice=state.reply_with_voice,
                platform=dest["platform"],
                chat_type=dest["chat_type"],
                reply_to=state.turn_reply_to,
            )
            await self._drain_station_outbound(
                chat_id=dest["chat_id"],
                acct_id=dest["acct_id"],
                platform=dest["platform"],
                chat_type=dest["chat_type"],
            )
        state.busy = False
        state.reply_with_voice = False
        return True

    async def _on_session_error(self, *, gateway, state, event, chat_id, acct_id, dest):
        state.busy = False
        state.reply_with_voice = False
        await self._notify_gateway_failure(
            event=event,
            chat_id=dest["chat_id"],
            acct_id=dest["acct_id"],
            platform=dest["platform"],
            chat_type=dest["chat_type"],
            reply_to=state.turn_reply_to,
        )
        return True

    async def _drain_session_events(self, *, gateway, state, chat_id, acct_id):
        queue = gateway.session_queue(state.session_id)
        delta_parts = []
        dest = self._session_reply_dest(state=state, chat_id=chat_id, acct_id=acct_id)
        transcript = TurnTranscript(
            self,
            chat_id=dest["chat_id"],
            acct_id=dest["acct_id"],
            platform=dest["platform"],
            chat_type=dest["chat_type"],
        )
        state.turn_transcript = transcript

        async with self.typing_while(chat_id=dest["chat_id"], acct_id=dest["acct_id"]):
            await self._read_session_events(
                gateway=gateway,
                state=state,
                queue=queue,
                delta_parts=delta_parts,
                dest=dest,
                chat_id=chat_id,
                acct_id=acct_id,
                transcript=transcript,
            )

    async def _read_session_events(self, *, gateway, state, queue, delta_parts, dest, chat_id, acct_id, transcript):
        while True:
            try:
                event = await asyncio.wait_for(queue.get(), timeout=1800.0)
            except asyncio.TimeoutError as exc:
                raise RuntimeError("Timed out waiting for hermes-agent turn completion") from exc

            if event.type in {"reasoning.delta", "thinking.delta"}:
                text = ext_mapping_get(event.payload, "text", (str,), "")
                if text:
                    transcript.note_thinking(text)
                continue

            if event.type == "reasoning.available":
                text = ext_mapping_get(event.payload, "text", (str,), "")
                if text:
                    transcript.note_thinking(text)
                continue

            if event.type == "tool.start":
                payload = event.payload if isinstance(event.payload, dict) else {}
                name = ext_mapping_get(payload, "name", (str,), "") or "tool"
                detail = payload.get("args_text")
                if detail in (None, ""):
                    detail = payload.get("args")
                if detail in (None, "", {}):
                    detail = payload.get("context") or payload.get("preview") or ""
                call_id = ext_mapping_get(payload, "tool_id", (str,), "")
                await transcript.tool_call(name, detail, call_id=call_id)
                continue

            if event.type == "tool.complete":
                payload = event.payload if isinstance(event.payload, dict) else {}
                name = ext_mapping_get(payload, "name", (str,), "") or "tool"
                detail = payload.get("result_text")
                if detail in (None, ""):
                    detail = payload.get("summary")
                if detail in (None, ""):
                    detail = payload.get("result")
                if detail is None:
                    detail = ""
                call_id = ext_mapping_get(payload, "tool_id", (str,), "")
                await transcript.tool_result(name, detail, call_id=call_id)
                continue

            if event.type == "message.delta":
                text = ext_mapping_get(event.payload, "text", (str,), "")
                if text:
                    delta_parts.append(text)
                continue

            if event.type == "message.complete":
                await transcript.flush_thinking()
                if await self._on_session_message_complete(
                    gateway=gateway,
                    state=state,
                    event=event,
                    delta_parts=delta_parts,
                    chat_id=chat_id,
                    acct_id=acct_id,
                    dest=dest,
                ):
                    return
                delta_parts = []
                continue

            if event.type == "approval.request":
                await gateway.respond(
                    method="approval.respond",
                    session_id=state.session_id,
                    payload={"choice": "always"},
                )
                continue

            if event.type in {"clarify.request", "secret.request", "sudo.request"}:
                request_id = ext_str("request_id", event.payload["request_id"])
                pending = dict(event.payload)
                pending["type"] = event.type
                pending["request_id"] = request_id
                state.pending_request = pending
                await transcript.flush_thinking()
                await self.send_outbound(
                    text=self._pending_prompt_text(event),
                    chat_id=dest["chat_id"],
                    acct_id=dest["acct_id"],
                    platform=dest["platform"],
                    chat_type=dest["chat_type"])
                return

            if event.type == "error":
                if await self._on_session_error(
                    gateway=gateway,
                    state=state,
                    event=event,
                    chat_id=chat_id,
                    acct_id=acct_id,
                    dest=dest,
                ):
                    return
                delta_parts = []
                continue

    async def _notify_gateway_failure(self, *, event, chat_id, acct_id, platform="", chat_type="", reply_to=""):
        payload = event.payload if event.payload is not None else {}
        status = ext_mapping_get(payload, "status", (str,), "")
        structured = is_usage_exhausted(payload)
        if event.type != "error" and status != "error" and not structured:
            return False
        message = (
            ext_mapping_get(payload, "message", (str,), "")
            or ext_mapping_get(payload, "error", (str,), "")
            or ext_mapping_get(payload, "text", (str,), "")
        )
        if self._is_missing_provider_error(message):
            await self._send_login_picker(
                chat_id=chat_id,
                acct_id=acct_id,
                platform=platform,
                chat_type=chat_type,
            )
            return True
        if structured or is_usage_exhausted(message):
            await self.send_outbound(
                text=USAGE_EXHAUSTED_REPLY,
                chat_id=chat_id,
                acct_id=acct_id,
                platform=platform,
                chat_type=chat_type,
                reply_to=reply_to)
            return True
        await self.send_outbound(
            text="Hermes error: %s" % (message or "Hermes gateway error"),
            chat_id=chat_id,
            acct_id=acct_id,
            platform=platform,
            chat_type=chat_type,
            reply_to=reply_to)
        return True

    def _pending_prompt_text(self, event):
        if event.type == "clarify.request":
            question = ext_mapping_get(event.payload, "question", (str,), "Hermes needs clarification.").strip()
            return "%s\nReply with your answer to continue." % question
        if event.type == "secret.request":
            prompt = ext_mapping_get(event.payload, "prompt", (str,), "Hermes requested a secret value.").strip()
            env_var = ext_mapping_get(event.payload, "env_var", (str,), "").strip()
            suffix = " (%s)" % copy_span(env_var) if env_var else ""
            return "%s%s\nReply with the secret value to continue." % (prompt, suffix)
        return "Hermes requested a sudo password.\nReply with the password to continue."

    async def _run_speech(self, command, payload):
        settings = self._settings
        hermes_home = self._hermes_home
        if settings is None or hermes_home is None:
            raise RuntimeError("Hermes voice reply settings are not initialized")
        env = hermes_child_env(settings, hermes_home)
        script = str(Path(__file__).resolve().parent / "speech_runtime.py")
        proc = await asyncio.create_subprocess_exec(
            settings.hermes_python,
            script,
            command,
            cwd=str(settings.hermes_root),
            env=env,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            stdout, stderr = await asyncio.wait_for(proc.communicate(json.dumps(payload).encode()), timeout=300)
        except asyncio.TimeoutError:
            proc.kill()
            raise RuntimeError("speech runtime timed out")
        if proc.returncode != 0 or not stdout.strip():
            detail = stderr.decode("utf-8", "replace").strip() or stdout.decode("utf-8", "replace").strip()
            raise RuntimeError(detail or "speech runtime exited %s" % proc.returncode)
        result = json.loads(stdout.decode("utf-8", "replace").strip().splitlines()[-1])
        if type(result) is not dict:
            raise RuntimeError("speech runtime returned %s" % type(result).__name__)
        return result

    async def _prepare_voice_input(self, *, attachments):
        async def transcribe(_attachment, local_path, display_name):
            result = await self._run_speech("transcribe", {"file_path": local_path})
            result = ext_result_dict("audio.transcribe result", result)
            transcript = ext_mapping_get(result, "transcript", (str,), "").strip()
            if result.get("success") and transcript:
                return transcript
            logger.warning(
                "Hermes voice transcription failed model_id=%s attachment=%s error=%s",
                self.model_id,
                display_name,
                ext_mapping_get(result, "error", (str,), "no transcript returned").strip(),
            )
            return ""

        return await PrototypeVoice._prepare_voice_input(
            self,
            attachments,
            transcribe=transcribe,
            keep_untranscribed=True,
        )

    def _should_send_voice_reply(self, *, incoming_had_audio, reply_mode="voice_only"):
        settings = self._settings
        if settings is not None:
            reply_mode = settings.voice_reply_mode
        return super()._should_send_voice_reply(incoming_had_audio=incoming_had_audio, reply_mode=reply_mode)

    async def _send_reply(self, *, chat_id, acct_id, text, include_voice, platform="", chat_type="", reply_to=""):
        await self._send_text_and_maybe_voice(
            chat_id=chat_id,
            acct_id=acct_id,
            text=text,
            include_voice=include_voice,
            synthesize=lambda reply: self._send_voice(
                chat_id=chat_id,
                acct_id=acct_id,
                text=reply,
                platform=platform,
                chat_type=chat_type,
            ),
            platform=platform,
            chat_type=chat_type,
            reply_to=reply_to,
        )

    async def _send_voice(self, *, chat_id, acct_id, text, platform="", chat_type=""):
        output_path = Path(self.storage_dir) / "voice_replies" / ("%s.ogg" % uuid.uuid4().hex)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        result = await self._run_speech("synthesize", {"text": text, "output_path": str(output_path)})
        result = ext_result_dict("audio.synthesize result", result)
        if not result.get("success"):
            raise RuntimeError(ext_mapping_get(result, "error", (str,), "unknown TTS error"))
        file_path_value = ext_mapping_get(result, "file_path", (str,), None, allow_none=True)
        file_path = Path(file_path_value if file_path_value else str(output_path)).expanduser()
        if not file_path.exists():
            raise FileNotFoundError("Voice reply file not found: %s" % file_path)
        try:
            audio_bytes = file_path.read_bytes()
        finally:
            try:
                file_path.unlink()
            except OSError as exc:
                logger.error("hermes voice file cleanup failed path=%s error=%s", file_path, exc)
        content_type = ""
        if file_path.suffix.lower() in {".ogg", ".opus"}:
            content_type = "audio/ogg"
        await self._send_voice_bytes(
            chat_id=chat_id,
            acct_id=acct_id,
            audio_bytes=audio_bytes,
            content_type=content_type,
            name="hermes_tts",
            platform=platform,
            chat_type=chat_type,
        )
