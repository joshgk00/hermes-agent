"""A Mattermost post ID, not prose in an arbitrary later message, owns a choice."""
import json
from datetime import datetime, timedelta, timezone, UTC
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from gateway.config import GatewayConfig, Platform, PlatformConfig
from gateway.platforms.event import MessageEvent
from gateway.run import GatewayRunner
from gateway.session import SessionEntry, SessionStore
from persistence.conversation.sessions import NewSession
from tests.gateway.fixtures.storage_handles import close_storage_handles, storage_handle

from plugins.platforms.mattermost.adapter import MattermostAdapter
from plugins.platforms.mattermost.choice_cards import (
    FINAL_CARD_PREFIX, completed_input_owner, register_card, store_for_home,
)
from approval import clarify_gateway as clarify


class Recovered(Exception):
    pass


def rig(tmp_path, *, profile=None):
    home = tmp_path / (profile or "default")
    adapter = MattermostAdapter(PlatformConfig(
        enabled=True, token="test", extra={"url": "https://mm.invalid"}))
    if profile:
        adapter.set_owner_profile(profile)
    adapter._bot_user_id = "bot"
    adapter._api_post = AsyncMock(return_value={"id": "card-post"})
    runner = GatewayRunner.__new__(GatewayRunner)
    runner._startup_restore_in_progress = False
    runner._scale_to_zero_note_real_inbound = lambda: None
    runner._hm_pre_gateway_dispatch_hook = AsyncMock(side_effect=lambda event, source: event)
    runner._is_user_authorized_for_source = lambda source, **kwargs: source.user_id == "owner"
    runner._admit_bot_message_for_source = lambda source: True
    runner._hm_estop_gate = lambda event, source, is_internal: None
    runner._session_key_for_source = lambda source: f"lane:{source.profile or 'default'}:{source.chat_id}:{source.thread_id or ''}"
    runner._resolve_profile_home_for_source = lambda source: tmp_path / (source.profile or "default")
    runner._hm_evict_idle_stale_agent = lambda _quick_key: (_ for _ in ()).throw(Recovered())
    adapter.gateway_runner = runner
    async def handle(event):
        await runner._handle_message(event)
    adapter.handle_message = handle
    return adapter, runner, home

def persisted_route(tmp_path, runner, source, key):
    store = SessionStore(sessions_dir=tmp_path / "sessions", config=GatewayConfig())
    store._db = storage_handle(tmp_path)
    now = datetime.now(UTC)
    entry = SessionEntry(session_id="sid", session_key=key, created_at=now, updated_at=now,
                         origin=source, platform=Platform.MATTERMOST)
    store._entries[key] = entry
    store._loaded = True
    store._save()
    runner.session_store = store
    return store, entry


def wire_post(text, *, sender="owner", room="dm", root="card-post", post_id="reply-1", channel_type="D"):
    return {"event": "posted", "data": {"channel_type": channel_type, "post": json.dumps({
        "id": post_id, "user_id": sender, "channel_id": room,
        "root_id": root, "message": text})}}


async def card(adapter, home, *, profile=None, thread_id=None):
    key = f"lane:{profile or 'default'}:dm:{thread_id or ''}"
    metadata = {"_mattermost_choice": {
        "user_id": "owner", "session_id": "sid", "thread_id": thread_id,
        "profile": profile, "home": str(home), "multi_select": False,
        "origin_post_id": "initial-user-post"}}
    result = await adapter.send_clarify("dm", "Which WACLI option?", ["Pause", "Proceed"],
                                        "clarify-1", key, metadata=metadata)
    assert result.success and result.message_id == "card-post"
    saved = store_for_home(home).get_by_message_id("card-post")
    assert saved and saved.metadata["question"] == "Which WACLI option?"
    assert saved.metadata["session_id"] == "sid"
    assert saved.room_id == "dm" and saved.session_key == key
    assert "Other" in saved.body and "1. Pause" in saved.body
    return key


@pytest.fixture(autouse=True)
def clear_waiters():
    with clarify._lock:
        clarify._entries.clear()
        clarify._session_index.clear()
    yield
    with clarify._lock:
        clarify._entries.clear()
        clarify._session_index.clear()


@pytest.mark.asyncio
async def test_live_number_resolves_waiter_once_and_keeps_approval_separate(tmp_path):
    adapter, _, home = rig(tmp_path)
    key = await card(adapter, home)
    waiter = clarify.register("clarify-1", key, "Which WACLI option?", ["Pause", "Proceed"])
    await adapter._handle_ws_event(wire_post("2"))
    assert waiter.event.is_set() and waiter.response == "Proceed"
    saved = store_for_home(home).get_by_message_id("card-post")
    assert saved is not None
    assert saved.resolved_action == "Proceed" and saved.resolved_by == "owner"
    assert saved.metadata["pending_answer"]["admitted"] is False
    assert store_for_home(home).acknowledge_completed_choice_waiters(key, "sid", "wrong-post") == 0
    assert store_for_home(home).acknowledge_completed_choice_waiters(key, "sid", "initial-user-post") == 1
    assert store_for_home(home).get_by_message_id("card-post").metadata["pending_answer"]["admitted"] is True
    assert "decision_resolved" in store_for_home(home).audit_path.read_text()
    await adapter._handle_ws_event(wire_post("1", post_id="reply-2"))
    assert waiter.response == "Proceed"
    assert not adapter._approval_reaction_state
    await adapter._handle_ws_event({"event": "reaction_added", "data": {"reaction": json.dumps({
        "post_id": "card-post", "user_id": "owner", "emoji_name": "white_check_mark"})}})
    assert not adapter._approval_reaction_state


@pytest.mark.asyncio
async def test_restart_recovers_verbatim_other_as_new_turn(tmp_path):
    adapter, runner, home = rig(tmp_path)
    await card(adapter, home)
    # A fresh adapter/runner has no process-local clarify entry. The same temp profile
    # reads the registered question, then the real inbound entry reaches turn admission.
    adapter, runner, _ = rig(tmp_path)
    seen = []
    incoming = []
    def reached_turn(_quick_key):
        seen.append((_quick_key, incoming[0].text, incoming[0].allow_gateway_control))
        raise Recovered()
    runner._hm_evict_idle_stale_agent = reached_turn
    async def dispatch(event):
        incoming.append(event)
        await runner._handle_message(event)
    adapter.handle_message = dispatch
    text = "Other: wait for a backup, then proceed with the revised sequence."
    with pytest.raises(Recovered):
        await adapter._handle_ws_event(wire_post(text))
    assert seen and seen[0][0] == "lane:default:dm:"
    assert "Which WACLI option?" in seen[0][1]
    assert "1. Pause" in seen[0][1] and "2. Proceed" in seen[0][1]
    assert text in seen[0][1] and seen[0][2] is False
    resolved = store_for_home(home).get_by_message_id("card-post")
    assert resolved is not None and resolved.resolved_action == text


@pytest.mark.asyncio
async def test_binding_denies_wrong_sender_room_expiry_and_profile(tmp_path):
    adapter, runner, home = rig(tmp_path)
    await card(adapter, home)
    events = []
    async def capture(event):
        events.append(event)
        await runner._handle_message(event)
    adapter.handle_message = capture
    await adapter._handle_ws_event(wire_post("1", sender="other"))
    await adapter._handle_ws_event(wire_post("1", room="elsewhere", post_id="reply-2"))
    assert not events or all(not e.metadata.get("_mattermost_card_post") for e in events)
    untouched = store_for_home(home).get_by_message_id("card-post")
    assert untouched is not None and not untouched.resolved
    # A card registered under a different profile home is not present in this one.
    _other, _, other_home = rig(tmp_path, profile="other")
    assert store_for_home(other_home).get_by_message_id("card-post") is None
    saved = store_for_home(home)
    with saved._exclusive():
        rows = saved._load()
        rows["card-post"]["expires_at"] = (datetime.now(UTC) - timedelta(days=1)).isoformat()
        saved._save(rows)
    await adapter._handle_ws_event(wire_post("1", post_id="reply-3"))
    expired = saved.get_by_message_id("card-post")
    assert expired is not None and not expired.resolved


@pytest.mark.asyncio
async def test_timeout_label_and_unrelated_prose_only_explicit_card_reply_recovers(tmp_path):
    adapter, runner, home = rig(tmp_path)
    key = await card(adapter, home)
    clarify.register("clarify-1", key, "Which WACLI option?", ["Pause", "Proceed"])
    assert clarify.wait_for_response("clarify-1", timeout=0.01) is None
    assert store_for_home(home).get_by_message_id("card-post") is not None
    # A normal later DM does not infer a card from a question-like message.
    plain = []
    async def capture(event):
        plain.append(event)
    adapter.handle_message = capture
    await adapter._handle_ws_event(wire_post("Is this different?", root="", post_id="plain"))
    assert plain[0].metadata == {}
    # An exact label in the verified origin is a card answer after the waiter has left.
    seen = []
    def reached_turn(_quick_key):
        seen.append(plain[-1].text)
        raise Recovered()
    runner._hm_evict_idle_stale_agent = reached_turn
    async def route(event):
        plain.append(event)
        await runner._handle_message(event)
    adapter.handle_message = route
    with pytest.raises(Recovered):
        await adapter._handle_ws_event(wire_post("Proceed", root="", post_id="label"))
    assert "Verbatim user answer:\nProceed" in seen[0]


@pytest.mark.asyncio
async def test_secondary_profile_and_thread_are_exactly_bound(tmp_path):
    adapter, runner, home = rig(tmp_path, profile="other")
    await card(adapter, home, profile="other", thread_id="original-root")
    captured = []
    async def capture(event):
        captured.append(event)
    adapter.handle_message = capture
    await adapter._handle_ws_event(wire_post("2", root="elsewhere", post_id="wrong-thread"))
    assert captured and not captured[-1].metadata.get("_mattermost_card_post")
    assert not store_for_home(home).get_by_message_id("card-post").resolved
    # The same root and same profile recover the late answer; default home stays empty.
    runner._hm_evict_idle_stale_agent = lambda _quick_key: (_ for _ in ()).throw(Recovered())
    async def route(event):
        await runner._handle_message(event)
    adapter.handle_message = route
    with pytest.raises(Recovered):
        await adapter._handle_ws_event(wire_post("2", root="original-root", post_id="right-thread"))
    assert store_for_home(home).get_by_message_id("card-post").resolved_action == "Proceed"
    assert store_for_home(tmp_path / "default").get_by_message_id("card-post") is None


def add_legacy_foreign_card(home):
    # Observed pre-schema Matrix row: no platform, and pre-dataclass field names.
    store = store_for_home(home)
    with store._exclusive():
        rows = store._load()
        rows["$legacy-event"] = {
            "decision_id": "D-legacy", "room_id": "!legacy:example.invalid",
            "message_id": "$legacy-event", "card_body": "Decision: D-legacy",
            "action_map": {"✅": "approve", "❌": "deny", "🗑": "close", "🗑️": "close"},
            "created_at": "2026-05-01T00:00:00+00:00", "expires_at": None,
            "resolved_action": None,
        }
        store._save(rows)
    return rows["$legacy-event"]


@pytest.mark.asyncio
async def test_threaded_recovery_ignores_legacy_foreign_card(tmp_path):
    adapter, _, home = rig(tmp_path)
    await card(adapter, home, thread_id="original-root")
    legacy = add_legacy_foreign_card(home)
    adapter, runner, _ = rig(tmp_path)
    runner._delivery_adapter_for = lambda source: adapter
    events = []
    async def route(event):
        events.append(event)
        await runner._handle_message(event)
    adapter.handle_message = route
    with pytest.raises(Recovered):
        await adapter._handle_ws_event(wire_post("2", root="original-root"))
    assert events[0].source.thread_id == "original-root"
    assert events[0].text.endswith("not as a command approval or broker token.")
    assert "Verbatim user answer:\nProceed" in events[0].text
    assert events[0].allow_gateway_control is False
    # A second fresh transport replays the saved answer in the same thread only.
    adapter, runner, _ = rig(tmp_path)
    runner._delivery_adapter_for = lambda source: adapter
    adapter.handle_message = route
    with pytest.raises(Recovered):
        await adapter.replay_pending_choice_answers([home])
    assert events[1].source.thread_id == "original-root"
    assert events[1].metadata["_mattermost_replay"] is True
    store = store_for_home(home)
    saved = store.get_by_message_id("card-post")
    assert saved is not None and saved.resolved_action == "Proceed"
    assert store._load()["$legacy-event"] == legacy


@pytest.mark.asyncio
@pytest.mark.parametrize("denial", ["sender", "room", "thread", "expired", "authorization"])
async def test_threaded_denial_with_legacy_foreign_card(tmp_path, denial):
    adapter, runner, home = rig(tmp_path)
    await card(adapter, home, thread_id="original-root")
    legacy = add_legacy_foreign_card(home)
    if denial == "expired":
        store = store_for_home(home)
        with store._exclusive():
            rows = store._load()
            rows["card-post"]["expires_at"] = "2000-01-01T00:00:00+00:00"
            store._save(rows)
    if denial == "authorization":
        runner._is_user_authorized_for_source = lambda source, **kwargs: False
    events = []
    async def route(event):
        events.append(event)
        if event.metadata.get("_mattermost_card_post"):
            await runner._handle_message(event)
    adapter.handle_message = route
    await adapter._handle_ws_event(wire_post(
        "2", root="wrong-root" if denial == "thread" else "original-root",
        sender="other" if denial == "sender" else "owner",
        room="elsewhere" if denial == "room" else "dm"))
    store = store_for_home(home)
    saved = store.get_by_message_id("card-post")
    assert saved is not None and not saved.resolved
    assert store.pending_choice_answers() == []
    assert all(not event.metadata.get("_mattermost_recovery_post") for event in events)
    assert store._load()["$legacy-event"] == legacy


@pytest.mark.asyncio
async def test_reply_to_card_cannot_turn_slash_text_into_approval(tmp_path):
    adapter, _runner, home = rig(tmp_path)
    await card(adapter, home)
    adapter._approval_reaction_state["approval"] = {"session_key": "unrelated"}
    await adapter._handle_ws_event(wire_post("/approve", post_id="slash"))
    assert not store_for_home(home).get_by_message_id("card-post").resolved
    assert "approval" in adapter._approval_reaction_state


@pytest.mark.asyncio
async def test_two_live_cards_in_one_dm_require_a_post_anchor(tmp_path):
    adapter, runner, home = rig(tmp_path)
    await card(adapter, home)
    register_card(home=home, message_id="new-card", room_id="dm", question="Another question?",
                  choices=["No", "Yes"], user_id="owner", session_key="lane:default:dm:",
                  session_id="sid", thread_id=None, profile=None)
    captured = []
    async def capture(event):
        captured.append(event)
    adapter.handle_message = capture
    await adapter._handle_ws_event(wire_post("2", root="", post_id="ambiguous"))
    assert captured and captured[-1].metadata == {}
    assert not store_for_home(home).get_by_message_id("card-post").resolved
    assert not store_for_home(home).get_by_message_id("new-card").resolved
    # A direct root still names exactly the original question.
    runner._hm_evict_idle_stale_agent = lambda _quick_key: (_ for _ in ()).throw(Recovered())
    async def route(event):
        await runner._handle_message(event)
    adapter.handle_message = route
    with pytest.raises(Recovered):
        await adapter._handle_ws_event(wire_post("2", post_id="anchored"))
    first = store_for_home(home).get_by_message_id("card-post")
    second = store_for_home(home).get_by_message_id("new-card")
    assert first is not None and first.resolved_action == "Proceed"
    assert second is not None and not second.resolved


@pytest.mark.asyncio
async def test_active_card_reply_bypasses_adapter_guard(tmp_path):
    adapter, _, home = rig(tmp_path)
    await card(adapter, home)
    seen = []
    async def inline(event):
        seen.append(event.text)
    adapter._dispatch_inline_reply = inline
    event = MessageEvent(text="Proceed", metadata={"_mattermost_card_post": "card-post"})
    await adapter._handle_message_while_active(event, "lane:default:dm:")
    assert seen == ["Proceed"]


@pytest.mark.asyncio
async def test_existing_thread_posts_at_actual_root_and_card_id_disambiguates(tmp_path):
    adapter, runner, home = rig(tmp_path)
    await card(adapter, home, thread_id="original-root")
    assert adapter._api_post.call_args.args[1]["root_id"] == "original-root"
    first = store_for_home(home).get_by_message_id("card-post")
    register_card(home=home, message_id="second-post", room_id="dm",
                  question="A different decision?", choices=["No", "Yes"],
                  user_id="owner", session_key="lane:default:dm:original-root",
                  session_id="sid", thread_id="original-root", profile=None,
                  card_id="Q-second")
    events = []
    async def route(event):
        events.append(event)
        await runner._handle_message(event)
    async def capture_bare(event):
        events.append(event)
    adapter.handle_message = capture_bare
    # A bare selection is ambiguous in the shared thread.
    await adapter._handle_ws_event(wire_post("2", root="original-root", post_id="bare"))
    assert events[-1].metadata == {}
    adapter.handle_message = route
    with pytest.raises(Recovered):
        await adapter._handle_ws_event(wire_post(
            f"{first.metadata['card_id']}: Other: pause until backup is verified",
            root="original-root", post_id="identified"))
    saved = store_for_home(home).get_by_message_id("card-post")
    assert saved.resolved and saved.resolved_action.endswith("backup is verified")
    assert not store_for_home(home).get_by_message_id("second-post").resolved
    before = len(events)
    await adapter._handle_ws_event(wire_post(
        f"{first.metadata['card_id']}: 1", root="original-root", post_id="duplicate"))
    assert len(events) == before


@pytest.mark.asyncio
async def test_crash_before_turn_admission_replays_only_saved_answer(tmp_path):
    adapter, runner, home = rig(tmp_path)
    await card(adapter, home)
    with pytest.raises(Recovered):
        await adapter._handle_ws_event(wire_post("Other: revise instructions", post_id="answer"))
    saved = store_for_home(home).get_by_message_id("card-post")
    assert saved.metadata["pending_answer"]["admitted"] is False
    adapter, runner, _ = rig(tmp_path)
    runner._delivery_adapter_for = lambda source: adapter
    seen = []
    async def replay(event):
        seen.append(event)
        await runner._handle_message(event)
    adapter.handle_message = replay
    with pytest.raises(Recovered):
        await adapter.replay_pending_choice_answers([home])
    assert len(seen) == 1
    assert seen[0].text.startswith("Reply to the registered Mattermost question card")
    assert "Other: revise instructions" in seen[0].text
    assert seen[0].allow_gateway_control is False
    store_for_home(home).acknowledge_choice_answer("card-post", "answer")
    await adapter.replay_pending_choice_answers([home])
    assert len(seen) == 1


@pytest.mark.asyncio
async def test_startup_replay_routes_pending_answer_through_real_admission(tmp_path, monkeypatch):
    adapter, runner, home = rig(tmp_path)
    await card(adapter, home)
    with pytest.raises(Recovered):
        await adapter._handle_ws_event(wire_post("Other: revise", post_id="answer"))
    adapter, runner, _ = rig(tmp_path)
    monkeypatch.setenv("HERMES_HOME", str(home))
    runner._delivery_adapter_for = lambda source: adapter
    runner._await_startup_warmup = AsyncMock()
    runner._drain_startup_restore_queue = AsyncMock(return_value=0)
    runner.adapters = {Platform.MATTERMOST: adapter}
    adapter._running = True
    seen = []
    async def replay(event):
        seen.append(event)
        await runner._handle_message(event)
    adapter.handle_message = replay
    await runner._finish_startup_restore()  # injected failure before turn admission
    assert len(seen) == 1 and seen[0].allow_gateway_control is False
    assert store_for_home(home).get_by_message_id("card-post").metadata["pending_answer"]["admitted"] is False


@pytest.mark.asyncio
@pytest.mark.parametrize("interposed", [None, "new", "resume"])
@pytest.mark.parametrize("live_waiter", [False, True])
async def test_context_overflow_reset_replays_only_into_its_own_new_session(
        tmp_path, monkeypatch, interposed, live_waiter):
    adapter, runner, home = rig(tmp_path)
    key = "lane:default:dm:"
    source = adapter.build_source(chat_id="dm", chat_type="dm", user_id="owner")
    monkeypatch.setenv("HERMES_HOME", str(home))
    store, entry = persisted_route(tmp_path, runner, source, key)
    key = await card(adapter, home)
    if live_waiter:
        waiter = clarify.register("clarify-1", key, "Which WACLI option?", ["Pause", "Proceed"])
        await adapter._handle_ws_event(wire_post("Other: revise instructions", post_id="answer"))
        assert waiter.event.is_set()
    else:
        with pytest.raises(Recovered):
            await adapter._handle_ws_event(wire_post("Other: revise instructions", post_id="answer"))
    assert store_for_home(home).get_by_message_id("card-post").metadata["pending_answer"]["admitted"] is False


    reply = MessageEvent(
        text="Which WACLI option?" if live_waiter else "Other: revise instructions",
        source=source, message_id="initial-user-post" if live_waiter else "answer",
        metadata={} if live_waiter else {"_mattermost_recovery_post": "card-post"})
    prepared = runner._PreparedTurn([], "", reply.text, None, None, None, "sid", "owner")
    runner._hmwa_resolve_session = AsyncMock(return_value=(source, entry, key))
    runner._hmwa_prepare_turn = AsyncMock(return_value=(prepared, None))
    runner._hmwa_shape_agent_response = AsyncMock(return_value=("Context too large", False, []))
    runner._evict_cached_agent = lambda _key: None
    runner._clear_conversation_scope = lambda *_a, **_kw: None
    runner._sync_telegram_topic_binding = lambda *_a, **_kw: None
    runner._hmwa_stop_typing_for_turn = AsyncMock()
    runner._hmwa_post_turn_hooks = AsyncMock()
    runner._hmwa_prepend_reasoning = lambda _result, response, *_args: response
    runner._hmwa_runtime_footer_line = lambda *_args: None
    runner._hmwa_deliver_turn_response = AsyncMock(return_value="Context too large")
    runner._clear_session_env = lambda _tokens: None
    runner._is_session_run_current = lambda *_args: True
    runner._reply_anchor_for_event = lambda _event: None
    runner._session_db = None
    runner.hooks = SimpleNamespace(emit=AsyncMock())
    writes = []
    original_append = store.append_to_transcript
    def record_append(sid, row, **kw):
        writes.append(row)
        return original_append(sid, row, **kw)
    store.append_to_transcript = record_append
    runner._refresh_agent_cache_message_count = AsyncMock()
    runner._run_agent = AsyncMock(return_value={
        "failed": True, "compression_exhausted": True, "error": "context length exceeded",
        "agent_persisted": False, "messages": [], "history_offset": 0,
    })

    if interposed:
        # The real entry point prepares the answer, then yields at its async reset.
        # A user /new or /resume wins the route lock before the CAS resumes.
        facade = runner.async_session_store
        actual_reset = facade.reset_session
        async def interleave(*args, **kwargs):
            if interposed == "new":
                store.reset_session(key)
            else:
                store.switch_session(key, "sid")
            return await actual_reset(*args, **kwargs)
        facade.reset_session = interleave

    result = await runner._handle_message_with_agent(reply, source, key, 1)
    assert not writes  # Overflow deliberately leaves no durable transcript user row.
    assert store_for_home(home).get_by_message_id("card-post").metadata["pending_answer"]["admitted"] is False
    if interposed:
        assert result is None
        runner._hmwa_deliver_turn_response.assert_not_awaited()
        restarted, fresh_runner, _ = rig(tmp_path)
        fresh = SessionStore(sessions_dir=tmp_path / "sessions", config=GatewayConfig())
        fresh._db = storage_handle(tmp_path)
        fresh.peek_session_id(key)  # warm the routing index before lock-held reads
        fresh.route_binding(key)
        fresh_runner.session_store = fresh
        fresh_runner._delivery_adapter_for = lambda source: restarted
        seen = []
        async def capture(event):
            seen.append(event)
        restarted.handle_message = capture
        await restarted.replay_pending_choice_answers([home])
        assert not seen
        return
    assert "Context too large" in result
    reset_id = store._entries[key].session_id
    assert reset_id != "sid"
    assert store_for_home(home).get_by_message_id("card-post").metadata["pending_answer"]["reset_session_id"] == reset_id
    reset_token = store.route_binding(key)[1]
    assert reset_token != entry.route_incarnation
    assert store_for_home(home).get_by_message_id("card-post").metadata["pending_answer"]["reset_route_incarnation"] == reset_token

    restarted, fresh_runner, _ = rig(tmp_path)
    restarted_store = SessionStore(sessions_dir=tmp_path / "sessions", config=GatewayConfig())
    restarted_store._db = storage_handle(tmp_path)
    restarted_store.peek_session_id(key)  # load the persisted routing index
    assert restarted_store._entries[key].session_id == reset_id
    fresh_runner.session_store = restarted_store
    fresh_runner._delivery_adapter_for = lambda _source: restarted
    seen = []
    async def replay(event):
        seen.append(event)
        await fresh_runner._handle_message(event)
    restarted.handle_message = replay
    with pytest.raises(Recovered):
        await restarted.replay_pending_choice_answers([home])
    assert len(seen) == 1 and "Other: revise instructions" in seen[0].text
    # A user-driven /new after the auto-reset is a new boundary, never a replay destination.
    restarted_store.reset_session(key)
    seen.clear()
    await restarted.replay_pending_choice_answers([home])
    assert not seen


@pytest.mark.asyncio
async def test_prepared_reset_crash_and_explicit_route_boundaries(tmp_path, monkeypatch):
    adapter, runner, home = rig(tmp_path)
    monkeypatch.setenv("HERMES_HOME", str(home))
    source = adapter.build_source(chat_id="dm", chat_type="dm", user_id="owner")
    key = "lane:default:dm:"
    store, entry = persisted_route(tmp_path, runner, source, key)
    await card(adapter, home)
    with pytest.raises(Recovered):
        await adapter._handle_ws_event(wire_post("Other: wait for backup", post_id="answer"))
    cards = store_for_home(home)
    assert cards.prepare_choice_reset(
        "card-post", session_key=key, session_id="sid", route_incarnation=entry.route_incarnation,
        answer_post_id="answer", next_session_id="proposed", next_route_incarnation="proposed-route")
    # A crash before reset leaves the original route (and answer) recoverable.
    restarted = SessionStore(sessions_dir=tmp_path / "sessions", config=GatewayConfig())
    restarted._db = storage_handle(tmp_path)
    restarted.peek_session_id(key)  # warm the routing index before lock-held reads
    assert restarted.route_binding(key) == ("sid", entry.route_incarnation)
    adapter2, runner2, _ = rig(tmp_path)
    runner2.session_store = restarted
    runner2._delivery_adapter_for = lambda _source: adapter2
    seen = []
    async def replay(event):
        seen.append(event)
    adapter2.handle_message = replay
    await adapter2.replay_pending_choice_answers([home])
    assert len(seen) == 1
    # Interleaved /new invalidates the compare-and-swap and both replay bindings.
    store.reset_session(key)
    assert store.reset_session(key, session_id="proposed", route_incarnation="proposed-route",
                               expected_session_id="sid",
                               expected_route_incarnation=entry.route_incarnation) is None
    fresh = SessionStore(sessions_dir=tmp_path / "sessions", config=GatewayConfig())
    fresh._db = storage_handle(tmp_path)
    fresh.peek_session_id(key)  # warm the routing index before lock-held reads
    fresh.route_binding(key)
    runner2.session_store = fresh
    seen.clear()
    await adapter2.replay_pending_choice_answers([home])
    assert not seen
    # /resume to the original ID changes its incarnation, including after restart.
    resumed = fresh.switch_session(key, "sid")
    assert resumed.session_id == "sid" and resumed.route_incarnation != entry.route_incarnation
    seen.clear()
    await adapter2.replay_pending_choice_answers([home])
    assert not seen


@pytest.mark.asyncio
async def test_channel_card_reply_without_mention_keeps_channel_allowlist(tmp_path):
    adapter, _runner, home = rig(tmp_path)
    key = await card(adapter, home)
    waiter = clarify.register("clarify-1", key, "Which WACLI option?", ["Pause", "Proceed"])
    await adapter._handle_ws_event(wire_post("2", channel_type="O"))
    assert waiter.response == "Proceed"

    adapter, _, _ = rig(tmp_path)
    adapter.config.extra["allowed_channels"] = "different-channel"
    captured = []
    async def capture(event):
        captured.append(event)
    adapter.handle_message = capture
    await adapter._handle_ws_event(wire_post("2", channel_type="O", post_id="next"))
    assert not captured


@pytest.mark.asyncio
async def test_final_card_requires_explicit_whole_answer_envelope(tmp_path):
    adapter, runner, home = rig(tmp_path)
    source = adapter.build_source(chat_id="dm", user_id="owner")
    runner._delivery_adapter_for = lambda source: adapter
    runner._should_send_voice_reply = lambda *args, **kwargs: False
    raw = FINAL_CARD_PREFIX + json.dumps({"question": "Which route?", "choices": ["Pause", "Proceed"]})
    deliver = runner._hmwa_deliver_turn_response
    result = await deliver(MessageEvent(text="hello", source=source), source,
                           SimpleNamespace(session_id="sid"), "lane:default:dm:", 1,
                           {}, [], raw, None, False)
    assert result is None
    assert store_for_home(home).get_by_message_id("card-post").metadata["question"] == "Which route?"
    # A plain question, including a visual option list, has no registered-card side effect.
    adapter._api_post.reset_mock()
    assert await deliver(MessageEvent(text="hello", source=source), source,
                         SimpleNamespace(session_id="sid"), "lane:default:dm:", 1,
                         {}, [], "Which route? 1. Pause 2. Proceed", None, False) == "Which route? 1. Pause 2. Proceed"
    adapter._api_post.assert_not_called()


@pytest.mark.asyncio
async def test_stale_final_card_is_never_registered_after_route_round_trip_or_post_race(tmp_path):
    adapter, runner, home = rig(tmp_path)
    source = adapter.build_source(chat_id="dm", chat_type="dm", user_id="owner")
    key = "lane:default:dm:"
    store, original = persisted_route(tmp_path, runner, source, key)
    raw = FINAL_CARD_PREFIX + json.dumps({"question": "Choose?", "choices": ["Hold", "Proceed"]})
    delivery = runner._hmwa_deliver_turn_response
    runner._delivery_adapter_for = lambda _source: adapter
    old = ("sid", original.route_incarnation)

    # A /new then /resume to the very same ID is not the same conversation route.
    store.reset_session(key)
    store.switch_session(key, "sid")
    assert await delivery(MessageEvent(text="hello", source=source), source, original,
                          key, 1, {}, [], raw, None, False, original_route=old) is None
    adapter._api_post.assert_not_awaited()
    assert store_for_home(home).get_by_message_id("card-post") is None

    # When the transition occurs during the awaited POST, compare and register
    # under the route lock. The remote post is retired, not admitted as a card.
    active = store.route_binding(key)
    async def post_then_move(path, payload):
        store.reset_session(key)
        store.switch_session(key, active[0])
        return {"id": "card-post"}
    adapter._api_post.side_effect = post_then_move
    adapter._api = AsyncMock(return_value={})
    result = await adapter.send_choice_card(
        chat_id="dm", question="Choose?", choices=["Hold", "Proceed"],
        session_key=key, session_id=active[0], route_incarnation=active[1],
        user_id="owner", home=str(home))
    assert not result.success
    assert store_for_home(home).get_by_message_id("card-post") is None
    adapter._api.assert_awaited_once_with("DELETE", "posts/card-post")


@pytest.mark.asyncio
@pytest.mark.parametrize("committed", [False, True])
async def test_compression_turn_replays_only_until_success_proof(tmp_path, monkeypatch, committed):
    adapter, runner, home = rig(tmp_path)
    key = "lane:default:dm:"
    source = adapter.build_source(chat_id="dm", chat_type="dm", user_id="owner")
    monkeypatch.setenv("HERMES_HOME", str(home))
    sessions, entry = persisted_route(tmp_path, runner, source, key)
    owner = completed_input_owner(source, "initial-user-post")
    await adapter.send_choice_card(
        chat_id="dm", question="Which WACLI option?", choices=["Pause", "Proceed"],
        session_key=key, session_id="sid", user_id="owner", home=str(home),
        clarify_id="clarify-1", origin_post_id="initial-user-post", origin_owner=owner)
    waiter = clarify.register("clarify-1", key, "Which WACLI option?", ["Pause", "Proceed"])
    await adapter._handle_ws_event(wire_post("Proceed", post_id="answer"))
    assert waiter.event.is_set()

    event = MessageEvent(text="Which WACLI option?", source=source, message_id="initial-user-post")
    prepared = runner._PreparedTurn([], "", event.text, None, None, None, "sid", owner)
    runner._hmwa_resolve_session = AsyncMock(return_value=(source, entry, key))
    runner._hmwa_prepare_turn = AsyncMock(return_value=(prepared, None))
    async def compressed(*_args, **_kwargs):
        sessions._db.sessions.create(NewSession(session_id="compressed-child", source="mattermost"))
        entry.session_id = "compressed-child"
        sessions._save()
        return "Done", False, [
            {"role": "user", "content": event.text, "display_metadata": {"gateway_input_owner": owner}},
            {"role": "assistant", "content": "Done", "display_metadata": {
                "gateway_completed_input_owner": owner}},
        ]
    runner._hmwa_shape_agent_response = compressed
    runner._hmwa_stop_typing_for_turn = AsyncMock()
    runner._hmwa_post_turn_hooks = AsyncMock()
    runner._hmwa_prepend_reasoning = lambda _result, response, *_args: response
    runner._hmwa_runtime_footer_line = lambda *_args: None
    runner._clear_session_env = lambda _tokens: None
    runner._is_session_run_current = lambda *_args: True
    runner._reply_anchor_for_event = lambda _event: None
    runner._session_db = None
    runner.hooks = SimpleNamespace(emit=AsyncMock())
    runner._refresh_agent_cache_message_count = AsyncMock()
    runner._run_agent = AsyncMock(return_value={"completed": True, "failed": False, "agent_persisted": False,
                                                "history_offset": 0, "messages": []})
    # Crash before the final row or after transcript commit but BEFORE card acknowledgment.
    cards = store_for_home(home)
    with monkeypatch.context() as crash:
        def crash_ack(*_args, **_kwargs):
            raise KeyboardInterrupt("crash before receipt")
        if committed:
            crash.setattr(cards.__class__, "acknowledge_completed_choice_waiters", crash_ack)
        else:
            async def crash_persist(**_kwargs):
                sessions.append_to_transcript("compressed-child", {
                    "role": "user", "content": event.text, "message_id": event.message_id})
                raise KeyboardInterrupt("crash before successful final row")
            crash.setattr(runner, "_hmwa_persist_turn_transcript", crash_persist)
        with pytest.raises(KeyboardInterrupt):
            await runner._handle_message_with_agent(event, source, key, 1)
    assert cards.get_by_message_id("card-post").metadata["pending_answer"]["admitted"] is False

    restarted, fresh_runner, _ = rig(tmp_path)
    fresh = SessionStore(sessions_dir=tmp_path / "sessions", config=GatewayConfig())
    fresh._db = storage_handle(tmp_path)
    fresh.peek_session_id(key)  # warm the routing index before lock-held reads
    assert fresh.route_binding(key) == ("compressed-child", entry.route_incarnation)
    fresh_runner.session_store = fresh
    fresh_runner._delivery_adapter_for = lambda _source: restarted
    seen = []
    async def capture(event):
        seen.append(event)
    restarted.handle_message = capture
    await restarted.replay_pending_choice_answers([home])
    assert len(seen) == (0 if committed else 1)
    assert cards.get_by_message_id("card-post").metadata["pending_answer"]["admitted"] is committed


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["done", "error", "eof"])
async def test_proxy_terminal_verdict_controls_recovered_answer_receipt(tmp_path, monkeypatch, outcome):
    adapter, runner, home = rig(tmp_path)
    monkeypatch.setenv("HERMES_HOME", str(home))
    source = adapter.build_source(chat_id="dm", chat_type="dm", user_id="owner")
    key = "lane:default:dm:"
    sessions, entry = persisted_route(tmp_path, runner, source, key)
    sessions._db.sessions.create(NewSession(session_id="sid", source="mattermost"))
    await card(adapter, home)
    with pytest.raises(Recovered):
        await adapter._handle_ws_event(wire_post("Other: wait for backup", post_id="answer"))

    response_text = 'data: {"choices":[{"delta":{"content":"Work noted"}}]}\n'
    chunks = [response_text] + (["data: [DONE]\n"] if outcome == "done" else [])

    class FakeResponse:
        status = 503 if outcome == "error" else 200
        content = None

        def __init__(self):
            self.content = self

        async def text(self):
            return "unavailable"

        async def iter_any(self):
            for chunk in chunks:
                yield chunk.encode()

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            pass

    class FakeSession:
        def post(self, *_args, **_kwargs):
            return FakeResponse()

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            pass

    runner._get_proxy_url = lambda: "http://proxy.invalid"
    runner._proxy_stream_consumer = lambda *_args: None
    runner._thread_metadata_for_source = lambda *_args: None
    adapter.send_typing = AsyncMock()
    runner._delivery_adapter_for = lambda _source: adapter
    runner._hmwa_resolve_session = AsyncMock(return_value=(source, entry, key))
    reply = MessageEvent(text="Other: wait for backup", source=source, message_id="answer",
                         metadata={"_mattermost_recovery_post": "card-post"})
    owner = completed_input_owner(source, "answer")
    prepared = runner._PreparedTurn([], "", reply.text, None, None, None, "sid", owner)
    runner._hmwa_prepare_turn = AsyncMock(return_value=(prepared, None))
    result_seen = []

    async def shape(result, *_args, **_kwargs):
        result_seen.append(result)
        return result["final_response"], False, result["messages"]

    runner._hmwa_shape_agent_response = shape
    runner._hmwa_stop_typing_for_turn = AsyncMock()
    runner._hmwa_post_turn_hooks = AsyncMock()
    runner._hmwa_prepend_reasoning = lambda _result, response, *_args: response
    runner._hmwa_runtime_footer_line = lambda *_args: None
    runner._hmwa_deliver_turn_response = AsyncMock(return_value="delivered")
    runner._clear_session_env = lambda _tokens: None
    runner._is_session_run_current = lambda *_args: True
    runner._reply_anchor_for_event = lambda _event: None
    runner._session_db = None
    runner.hooks = SimpleNamespace(emit=AsyncMock())
    runner._refresh_agent_cache_message_count = AsyncMock()

    async def run_proxy(**kwargs):
        return await runner._run_agent_via_proxy(
            kwargs["message"], kwargs["context_prompt"], kwargs["history"],
            kwargs["source"], kwargs["session_id"], session_key=kwargs["session_key"],
            run_generation=kwargs["run_generation"])

    runner._run_agent = run_proxy
    with patch("aiohttp.ClientSession", return_value=FakeSession()), patch("aiohttp.ClientTimeout"), \
            patch("gateway.run._load_gateway_config", return_value={}):
        await runner._handle_message_with_agent(reply, source, key, 1)

    completed = outcome == "done"
    assert result_seen[0]["completed"] is completed
    assert result_seen[0]["failed"] is not completed
    rows = sessions.load_transcript("sid")
    assert any((row.get("display_metadata") or {}).get("gateway_completed_input_owner") == owner
               for row in rows) is completed
    saved = store_for_home(home).get_by_message_id("card-post")
    assert saved.metadata["pending_answer"]["admitted"] is completed

    restarted, fresh_runner, _ = rig(tmp_path)
    fresh = SessionStore(sessions_dir=tmp_path / "sessions", config=GatewayConfig())
    fresh._db = storage_handle(tmp_path)
    fresh.peek_session_id(key)  # warm the routing index before lock-held reads
    assert fresh.route_binding(key) == ("sid", entry.route_incarnation)
    fresh_runner.session_store = fresh
    fresh_runner._delivery_adapter_for = lambda _source: restarted
    seen = []
    async def capture(event):
        seen.append(event)
    restarted.handle_message = capture
    await restarted.replay_pending_choice_answers([home])
    assert len(seen) == (0 if completed else 1)
    fresh.reset_session(key)  # An explicit /new must not route even a failed answer elsewhere.
    seen.clear()
    await restarted.replay_pending_choice_answers([home])
    assert not seen
