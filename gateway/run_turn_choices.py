"""Turn-choice delivery: explicit final choice cards, waiter acknowledgement."""
from __future__ import annotations
import logging

logger = logging.getLogger(__name__)


class GatewayChoiceTurnMixin:
    async def _hmwa_deliver_turn_response(
        self, event, source, session_entry, session_key, run_generation,
        agent_result, agent_messages, response, _footer_line, _intentional_silence,
        *, original_route=None, origin_owner=None,
    ):
        """Final delivery decisions: intentional silence, voice reply, streamed-turn media/footer.
        Returns the text for the adapter to send, or ``None`` when already delivered."""
        import gateway.run_turn as _retained_facade
        if _retained_facade.diagnostic_wake_muted(event):
            return None
        # Intentional silence is a delivery decision: the [SILENT] turn stays persisted (alternation).
        if _intentional_silence:
            _retained_facade.logger.info("Suppressing intentional silence marker for session %s", session_entry.session_id)
            response = ""

        adapter = self._delivery_adapter_for(source)
        if (source.platform == _retained_facade.Platform.MATTERMOST and adapter is not None and response
                and not _intentional_silence and not agent_result.get("already_sent")
                and not agent_result.get("failed")):
            from plugins.platforms.mattermost.choice_cards import explicit_final_card
            raw_final = response.removesuffix(f"\n\n{_footer_line}") if _footer_line else response
            choice = explicit_final_card(raw_final)
            if choice and callable(getattr(adapter, "send_choice_card", None)):
                if (original_route is not None and self.session_store.route_binding(session_key) !=
                        (session_entry.session_id, original_route[1])):
                    return None  # /new or /resume has superseded this turn, even if its ID returned.
                result = await adapter.send_choice_card(  # type: ignore[attr-defined]
                    chat_id=source.chat_id, question=choice[0], choices=choice[1],
                    session_key=session_key,
                    session_id=session_entry.session_id,
                    user_id=source.user_id, home=str(self._resolve_profile_home_for_source(source)),  # type: ignore[attr-defined]
                    thread_id=source.thread_id, profile=source.profile,
                    origin_post_id=event.message_id,
                    origin_owner=origin_owner,
                    route_incarnation=original_route[1] if original_route is not None else None)
                if result.success and result.message_id:
                    return None
                if (original_route is not None and self.session_store.route_binding(session_key) !=
                        (session_entry.session_id, original_route[1])):
                    return None  # never deliver the failure text into a replacement route
                _retained_facade.logger.warning("Explicit Mattermost final choice card could not be registered: %s", result.error)
                return "Choice card could not be delivered. Please ask again."
        # Auto voice reply (TTS audio before the text) unless streaming TTS already delivered audio.
        _streaming_tts_done = adapter is not None and bool(
            getattr(adapter, "_streaming_tts_turn_completed", lambda *_a, **_k: False)(session_key, run_generation)
        )
        if not _streaming_tts_done and self._should_send_voice_reply(
            event, response, agent_messages, already_sent=bool(agent_result.get("already_sent")),
        ):
            await self._send_voice_reply(event, response)

        # Streamed responses still need MEDIA: files delivered (chunks carry the tags verbatim). Never
        # skip when the agent failed: the error text is new content streaming didn't show.
        if agent_result.get("already_sent") and not agent_result.get("failed"):
            # The queued-follow-up lane uploads this response's attachments itself; re-scanning here
            # would upload every file a second time.
            from gateway.platforms.base import _mark_notify_metadata
            _footer_captioned = False  # the footer rode the last photo's caption (#74547)
            if response and adapter and not agent_result.get("media_already_delivered"):
                # This media completes the user-visible reply: mark it notify-worthy like the
                # non-streamed attachments (#144897) — in `important` mode it must still ring.
                _footer_captioned = await self._deliver_media_from_response(
                    response, event, adapter, footer_line="" if _intentional_silence else _footer_line,
                    thread_metadata=_mark_notify_metadata(self._event_thread_metadata(event, source)))
            # An uncertain streamed final is ledgered for marked resend (non-reasoning turns only:
            # when show_reasoning is on, the answer is not streamed, so this turn is not already_sent).
            if response and adapter and agent_result.get("delivery_uncertain"):
                await self._ledger_uncertain_streamed_final(event, session_key, response, adapter)
            # Streaming delivered the body, but the footer was held back (`not already_sent` gate).
            if _footer_line and adapter and not _intentional_silence and not _footer_captioned:
                try:
                    await adapter.send(source.chat_id, _footer_line, metadata=self._event_thread_metadata(event, source))
                except Exception as _e:
                    logger.debug("trailing footer send failed: %s", _e, exc_info=True)
            # Return None so the body isn't sent twice; stash the delivered text on the event for the
            # /loop and /goal hooks that read the return value.
            with _retained_facade.suppress(Exception):
                event._streamed_final_response = str(response or "")
            return None

        return response

    async def _hmwa_acknowledge_choice(self, *, event, source, session_entry, session_key,
                                        transcript_persisted, agent_result, prepared,
                                        _run_start_session_id, _run_start_route_incarnation):
        from gateway.config import Platform
        _choice_post = (getattr(event, "metadata", None) or {}).get("_mattermost_recovery_post")
        choice_consumed = False
        card_store = None
        if source.platform == Platform.MATTERMOST:
            from plugins.platforms.mattermost.choice_cards import store_for_home
            card_store = store_for_home(self._resolve_profile_home_for_source(source))
        has_waiter = (card_store is not None and not _choice_post and
                      card_store.pending_choice_waiter_for_turn(
                          session_key, _run_start_route_incarnation, event.message_id))
        if (transcript_persisted and agent_result.get("completed") is True
                and not agent_result.get("failed") and not agent_result.get("partial")
                and not agent_result.get("interrupted")
                and (_choice_post or has_waiter) and prepared.persistence_owner):
            # A successful return without a durable final row is not proof that
            # the reply was consumed. This same marker also settles a crash
            # between the agent's final flush and the card-store acknowledgment.
            rows = await self.async_session_store.load_transcript(session_entry.session_id)
            choice_consumed = any(
                row.get("role") == "assistant" and
                (row.get("display_metadata") or {}).get("gateway_completed_input_owner") ==
                prepared.persistence_owner for row in rows)
        if choice_consumed and _choice_post and event.message_id:
            card_store.acknowledge_choice_answer(_choice_post, event.message_id)
        elif choice_consumed and has_waiter:
            card_store.acknowledge_completed_choice_waiters(
                session_key, _run_start_session_id, event.message_id,
                route_incarnation=_run_start_route_incarnation)
