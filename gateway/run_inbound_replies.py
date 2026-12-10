"""Reply-claim mixins for the inbound pipeline (message replies that resume in-flight work)."""
from __future__ import annotations
from typing import Optional
from gateway.platforms.event import MessageEvent
from gateway.config import Platform
from gateway.session import SessionSource

class GatewayRepliesMixin:
    async def _hm_pending_reply_intercepts(
        self, event: MessageEvent, source: SessionSource, _quick_key: str
    ) -> Optional[str]:
        """Replies owned by in-flight work: pending /update prompt, clarify, slash-confirm.
        Only events that may control the gateway (``allow_gateway_control``) can answer them, never
        an admitted turn: it was offered here before its commit, or a slash command queued it."""
        from gateway.session_ingress import executing_admission
        if not event.allow_gateway_control or getattr(event, "_fifo_only", False) or executing_admission.get():
            return None
        _reply = self._hm_update_prompt_reply(event, _quick_key)
        if _reply is None:
            _reply = await self._hm_clarify_reply(event, source, _quick_key)
        if _reply is None:
            _reply = await self._hm_slash_confirm_reply(event, _quick_key)
        return _reply

    async def _hm_pre_turn_intercepts(
        self, event: MessageEvent, source: SessionSource, _quick_key: str, is_internal: bool
    ) -> tuple[bool, Optional[str]]:
        """``(True, reply)`` when a person's message ends here, before every turn path (authority
        FIFO, busy steer/interrupt, idle): a pending-reply intercept answered it, or ``/mute``
        drops it (``reply`` None). Answers to a prompt Hermes is waiting on (clarify, confirm, a
        bare yes/no to a blocking approval) pierce the mute, so the running turn never hangs on
        them; commands pierce it too. Internal events skip both, so completions are never lost."""
        if is_internal:
            return False, None
        _reply = await self._hm_pending_reply_intercepts(event, source, _quick_key)
        if _reply is not None:
            return True, _reply
        if not self._mute_drops(event):
            return False, None
        if self._is_session_running(_quick_key):
            await self._route_plaintext_approval_while_busy(event, _quick_key)
        return True, None

    def _hm_mattermost_choice_reply(self, event: MessageEvent, source: SessionSource,
                                    session_key: str) -> Optional[str]:
        """Claim a registered card after authorization; recover a missing waiter as a user turn."""
        post_id = (event.metadata or {}).get("_mattermost_card_post")
        if (source.platform != Platform.MATTERMOST or event.internal or not event.allow_gateway_control
                or not isinstance(post_id, str) or not post_id):
            return None
        post = event.raw_message
        if (not isinstance(post, dict) or post.get("id") != event.message_id
                or post.get("user_id") != source.user_id or post.get("channel_id") != source.chat_id
                or post.get("message") != event.text):
            return ""  # a plugin rewrite cannot turn a card into an approval
        from plugins.platforms.mattermost.choice_cards import choice_value, recovery_text, store_for_home
        from approval import clarify_gateway as clarify_mod

        store = store_for_home(self._resolve_profile_home_for_source(source))  # type: ignore[attr-defined]
        card = store.get_by_message_id(post_id)
        if (not card or card.metadata.get("kind") != "mattermost_choice"
                or card.platform != "mattermost" or card.room_id != source.chat_id
                or card.thread_id != source.thread_id or card.session_key != session_key
                or card.metadata.get("user_id") != source.user_id
                or card.metadata.get("profile") != source.profile
                or post.get("root_id") not in ({None, "", card.message_id} if card.thread_id is None
                                                else {card.thread_id})):
            return ""  # failed binding must not fall through as ordinary work
        session_store = getattr(self, "session_store", None)
        binding = session_store.route_binding(session_key) if session_store is not None else None
        pending_answer = card.metadata.get("pending_answer") or {}
        if session_store is not None:
            original = (card.metadata.get("session_id"), card.metadata.get("route_incarnation"))
            successor = (pending_answer.get("reset_session_id"),
                         pending_answer.get("reset_route_incarnation"))
            if (binding is None or not binding[1]
                    or not (binding[1] == original[1] or (
                        card.resolved and event.metadata.get("_mattermost_replay") is True
                        and pending_answer.get("admitted") is False and binding == successor))):
                return ""  # /new changed the conversation owning this card
        answer = choice_value(card, event.text, anchored=bool(event.metadata.get("_mattermost_card_anchored")))
        if not answer or (not card.resolved and store.is_expired(card)):
            return ""
        if card.resolved:
            # Only startup recovery may replay the SAME persisted wire post.
            if not (event.metadata.get("_mattermost_replay") is True
                    and pending_answer.get("admitted") is False
                    and pending_answer.get("post") == {k: post.get(k) for k in
                          ("id", "user_id", "channel_id", "root_id", "message")}
                    and card.resolved_action == answer):
                return ""
            claimed = card
        else:
            claimed = store.claim_choice_answer(
                post_id, action=answer, user_id=source.user_id or "",
                answer_post={k: post.get(k) for k in ("id", "user_id", "channel_id", "root_id", "message")},
                channel_type="D" if source.chat_type == "dm" else "O")
        if claimed is None:
            return ""
        pending = clarify_mod.get_pending_for_session(session_key, include_choice_prompts=True)
        if (card.metadata.get("clarify_id") and pending is not None
                and pending.clarify_id == card.metadata["clarify_id"]
                and clarify_mod.resolve_gateway_clarify(pending.clarify_id, answer)):
            return ""
        event.text = recovery_text(claimed, answer)
        event.allow_gateway_control = False  # never parse answer text as a slash approval
        event.metadata["_mattermost_recovery_post"] = post_id
        return None
