"""Kanban wake presentation through real adapter admission, runner and final delivery."""
import asyncio
import json
import sys
import threading
import types
from typing import Any
from pathlib import Path

import pytest
import hermes_yaml as yaml

import gateway.run as gateway_run
from gateway.config import GatewayConfig, Platform, PlatformConfig, StreamingConfig
from gateway.platforms.base import BasePlatformAdapter, SendResult
from gateway.platforms.event import MessageEvent, MessageType
from gateway.session import SessionSource, build_session_key
from gateway.wake import deliver_wake
from hermes_constants import get_hermes_home


class RecordingAdapter(BasePlatformAdapter):
    supports_status_text = True

    def __init__(self):
        super().__init__(PlatformConfig(enabled=True), Platform.MATTERMOST)
        self.sent = []
        self.edits = []
        self.typing = []
        self.voices = []
        self.progress_seen = threading.Event()

    async def connect(self, *, is_reconnect=False):
        return True

    async def disconnect(self):
        pass

    async def send(self, chat_id, content, reply_to=None, metadata=None):
        self.sent.append((chat_id, content, metadata))
        if "first-command" in content:
            self.progress_seen.set()
        return SendResult(success=True, message_id=f"post-{len(self.sent)}")

    async def edit_message(self, chat_id, message_id, content, **kwargs):
        self.edits.append((chat_id, message_id, content))
        return SendResult(success=True, message_id=message_id)

    async def send_typing(self, chat_id, metadata=None):
        self.typing.append(chat_id)

    async def send_voice(self, chat_id, audio_path, caption=None, reply_to=None, metadata=None, **kwargs):
        self.voices.append((chat_id, audio_path))
        return SendResult(success=True, message_id="voice-post")

    async def get_chat_info(self, chat_id):
        return {"id": chat_id}


class PresentationAgent:
    adapter: Any = None
    final = "[SILENT]"
    approval = False
    homes = []
    started = None
    release: Any = None
    wake_started: Any = None
    wake_release: Any = None

    def __init__(self, **kwargs):
        self.tools = []
        self.tool_progress_callback: Any = None
        self.interim_assistant_callback: Any = None
        self.stream_delta_callback: Any = None
        self.status_callback: Any = None
        self.background_review_callback: Any = None

    def run_conversation(self, message, conversation_history=None, **kwargs):
        self.homes.append(str(get_hermes_home()))
        if self.wake_started is not None and "routine follow-through" in message:
            self.wake_started.set()
            assert self.wake_release.wait(10), "test did not release queued wake"
        if self.started is not None:
            self.started.set()
            assert self.release.wait(10), "test did not release agent"
        cb = self.tool_progress_callback
        if cb:
            cb("tool.started", "terminal", "first-command", {})
            assert self.adapter.progress_seen.wait(10), "human command preview was not delivered"
            cb("tool.started", "terminal", "second-command", {})
            cb("_thinking", "routine thinking")
        if self.interim_assistant_callback:
            self.interim_assistant_callback("routine commentary")
        if self.stream_delta_callback:
            self.stream_delta_callback("routine draft")
        self.status_callback("info", "routine status")
        self.background_review_callback("routine memory notification")
        if self.approval:
            from tools.approval import _gateway_notify_cb
            from tools.approval_context import get_current_session_key
            notify = _gateway_notify_cb(get_current_session_key())
            assert callable(notify)
            notify({"command": "bounded-operation", "description": "needs human approval",
                    "request_id": "quiet-approval"})
        return {"final_response": self.final,
                "messages": [{"role": "user", "content": message},
                             {"role": "assistant", "content": self.final}],
                "api_calls": 1, "completed": True, "failed": False}


def rig(monkeypatch, tmp_path):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    monkeypatch.setenv("HERMES_PROFILE", "default")
    monkeypatch.delenv("HERMES_TOOL_PROGRESS_MODE", raising=False)
    (tmp_path / "config.yaml").write_text(yaml.safe_dump({"display": {
        "tool_progress": "all", "tool_progress_grouping": "accumulate",
        "platforms": {"mattermost": {"streaming": True, "thinking_progress": True,
                                     "interim_assistant_messages": True}}}}))
    monkeypatch.setattr(gateway_run, "_hermes_home", tmp_path)
    monkeypatch.setattr(gateway_run, "_resolve_runtime_agent_kwargs", lambda: {"api_key": "test"})
    monkeypatch.setitem(sys.modules, "run_agent", types.SimpleNamespace(AIAgent=PresentationAgent))
    runner = gateway_run.GatewayRunner(GatewayConfig(multiplex_profiles=False,
                                                    streaming=StreamingConfig(enabled=True)))
    monkeypatch.setattr(runner, "_is_user_authorized_for_source", lambda source, **kwargs: True)
    adapter = RecordingAdapter()
    runner.adapters = {Platform.MATTERMOST: adapter}
    adapter.set_message_handler(runner._handle_message)
    adapter.set_busy_session_handler(runner._handle_active_session_busy_message)
    monkeypatch.setattr(PresentationAgent, "adapter", adapter)
    monkeypatch.setattr(PresentationAgent, "homes", [])
    monkeypatch.setattr(PresentationAgent, "started", None)
    monkeypatch.setattr(PresentationAgent, "release", None)
    monkeypatch.setattr(PresentationAgent, "wake_started", None)
    monkeypatch.setattr(PresentationAgent, "wake_release", None)
    source = SessionSource(platform=Platform.MATTERMOST, chat_id="bound-origin", chat_type="dm",
                           user_id="owner", profile="default")
    def synthesize(*, text, output_path, **kwargs):
        Path(output_path).write_bytes(b"test-only audio fixture")
        return json.dumps({"success": True, "file_path": output_path})
    monkeypatch.setattr("tools.tts_tool.text_to_speech_tool", synthesize)
    return runner, adapter, source


async def finish(adapter):
    tasks = list(adapter._session_tasks.values())
    assert tasks, "adapter did not admit the turn"
    await asyncio.wait_for(asyncio.gather(*tasks), 20)


@pytest.mark.asyncio
@pytest.mark.parametrize("voice_mode", ["off", "all", "auto"])
@pytest.mark.parametrize("internal,kind,final,approval", [
    (True, "kanban", "[SILENT]", False),
    (True, "kanban", "Decision needed: choose the bounded route.", False),
    (True, "kanban", "Blocked: permission is missing.", False),
    (True, "kanban", "Completed: verification passed.", False),
    (True, "kanban", "[SILENT]", True),
    (False, "kanban", "Human work completed.", False),
    (False, None, "Human work completed.", False),
    (True, None, "Other notification completed.", False),
])
async def test_wake_and_human_delivery(monkeypatch, tmp_path, internal, kind, final, approval, voice_mode):
    runner, adapter, source = rig(monkeypatch, tmp_path)
    if voice_mode == "auto":
        adapter._auto_tts_default = True
    else:
        runner._voice_mode[runner._voice_key_for_source(source)] = voice_mode
    monkeypatch.setattr(PresentationAgent, "final", final)
    monkeypatch.setattr(PresentationAgent, "approval", approval)
    try:
        if internal:
            await deliver_wake(adapter, text="internal Kanban follow-through wake; return [SILENT]",
                               source=source, wake_kind=kind)
        else:
            await adapter.handle_message(MessageEvent(
                text="internal Kanban follow-through wake; return [SILENT]", source=source,
                message_id="human-post", metadata={"wake_kind": kind}))
        await finish(adapter)
        public = [content for chat, content, meta in adapter.sent]
        assert all(chat == "bound-origin" for chat, content, meta in adapter.sent)
        assert "[SILENT]" not in public
        if internal and kind == "kanban":
            assert adapter.typing == []
            assert adapter.edits == []
            assert adapter.voices == []
            expected = ([final] if final != "[SILENT]" else [])
            if approval:
                assert len(public) == 1 and "bounded-operation" in public[0]
                assert adapter.sent[0][2]["is_approval_prompt"] is True
            else:
                assert public == expected
        else:
            assert adapter.typing
            assert any("first-command" in content for content in public)
            assert any("first-command" in content and "second-command" in content
                       for chat, post, content in adapter.edits)
            assert public.count(final) == 1
            assert len(adapter.voices) == (0 if voice_mode == "off" else 1)
    finally:
        runner._shutdown_executor()
        runner.session_store.close_all_db_handles()
        runner.close_all_session_db_handles()


@pytest.mark.asyncio
@pytest.mark.parametrize("opening_type,opening_internal", [
    (MessageType.TEXT, False), (MessageType.VOICE, False), (MessageType.TEXT, True),
])
async def test_queued_kanban_wake_rebinds_presentation_for_each_turn(monkeypatch, tmp_path, opening_type, opening_internal):
    runner, adapter, source = rig(monkeypatch, tmp_path)
    runner._voice_mode[runner._voice_key_for_source(source)] = "all"
    adapter._auto_tts_default = True
    monkeypatch.setattr(PresentationAgent, "final", "Completed: verification passed.")
    monkeypatch.setattr(PresentationAgent, "approval", False)
    entered, release = threading.Event(), threading.Event()
    wake_entered, wake_release = threading.Event(), threading.Event()
    monkeypatch.setattr(PresentationAgent, "started", entered)
    monkeypatch.setattr(PresentationAgent, "release", release)
    monkeypatch.setattr(PresentationAgent, "wake_started", wake_entered)
    monkeypatch.setattr(PresentationAgent, "wake_release", wake_release)
    try:
        if opening_internal:
            await deliver_wake(adapter, text="initial check", source=source, wake_kind="kanban")
        else:
            await adapter.handle_message(MessageEvent(text="human work", source=source, message_id="human-post",
                                                     message_type=opening_type))
        assert await asyncio.to_thread(entered.wait, 10)
        if opening_internal:
            await adapter.handle_message(MessageEvent(text="routine follow-through", source=source,
                                                     message_id="queued-human-post"))
        else:
            await deliver_wake(adapter, text="routine follow-through", source=source, wake_kind="kanban")
        release.set()
        assert await asyncio.to_thread(wake_entered.wait, 10)
        assert ("bound-origin" in adapter._typing_paused) is not opening_internal
        wake_release.set()
        await finish(adapter)
        finals = [content for chat, content, meta in adapter.sent
                  if content == "Completed: verification passed."]
        assert len(finals) == 2  # one final for each distinct turn, no stream duplicate
        previews = [content for chat, content, meta in adapter.sent if "first-command" in content]
        assert len(previews) == 1  # human preview only; queued wake remains quiet
        assert len(PresentationAgent.homes) == 2
        assert len(adapter.voices) == int(opening_internal)  # terminal turn owns final voice policy
        # A later human turn must not inherit the cached agent's quiet callbacks.
        adapter.progress_seen.clear()
        await adapter.handle_message(MessageEvent(text="more human work", source=source, message_id="human-post-2"))
        await finish(adapter)
        assert len([content for chat, content, meta in adapter.sent if "first-command" in content]) == 2
        assert len(adapter.voices) == int(opening_internal) + 1  # later human retains voice-all
    finally:
        release.set()
        wake_release.set()
        runner._shutdown_executor()
        runner.session_store.close_all_db_handles()
        runner.close_all_session_db_handles()


@pytest.mark.asyncio
async def test_quiet_wake_profile_scope_a_b_a(monkeypatch, tmp_path):
    runner, primary, _source = rig(monkeypatch, tmp_path)
    homes = {"default": tmp_path, "secondary": tmp_path / "profiles" / "secondary"}
    homes["secondary"].mkdir(parents=True)
    (homes["secondary"] / "config.yaml").write_text(
        (tmp_path / "config.yaml").read_text(encoding="utf-8"), encoding="utf-8")
    monkeypatch.setattr(Path, "home", lambda: tmp_path / "os-home")
    monkeypatch.setattr("hermes_cli.profiles.profiles_to_serve", lambda **kwargs: list(homes.items()))
    monkeypatch.setattr("hermes_cli.profiles.get_profile_dir", lambda name: homes[name])
    monkeypatch.setattr("hermes_cli.profiles.profile_exists", lambda name: name in homes)
    runner.config.multiplex_profiles = True
    from agent.secret_scope import set_multiplex_active
    set_multiplex_active(True)
    secondary = RecordingAdapter()
    secondary.set_owner_profile("secondary")
    runner._profile_adapters = {"secondary": {Platform.MATTERMOST: secondary}}
    primary.gateway_runner = secondary.gateway_runner = runner
    primary.set_message_handler(runner._make_default_profile_message_handler())
    secondary.set_message_handler(runner._make_profile_message_handler("secondary"))
    monkeypatch.setattr(PresentationAgent, "final", "Completed: owner-scoped check.")
    monkeypatch.setattr(PresentationAgent, "approval", False)
    try:
        for name, adapter in (("default", primary), ("secondary", secondary), ("default", primary)):
            owned = adapter.build_source(chat_id="bound-origin", chat_type="dm", user_id="owner")
            await deliver_wake(adapter, text="internal check", source=owned, wake_kind="kanban")
            await finish(adapter)
        assert PresentationAgent.homes == [str(homes["default"]), str(homes["secondary"]), str(homes["default"])]
        assert [text for chat, text, meta in primary.sent] == ["Completed: owner-scoped check."] * 2
        assert [text for chat, text, meta in secondary.sent] == ["Completed: owner-scoped check."]
        assert not primary.typing and not secondary.typing
        assert not primary.edits and not secondary.edits
        assert (homes["default"] / "state.db").is_file()
        assert (homes["secondary"] / "state.db").is_file()
    finally:
        set_multiplex_active(False)
        runner._shutdown_executor()
        runner.session_store.close_all_db_handles()
        runner.close_all_session_db_handles()
