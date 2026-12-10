"""Explicit Mattermost choice cards and exact-origin reply correlation.

The transport only labels a candidate. The gateway runner performs authorization and
claims the durable card after its normal ingress gates, never in the WebSocket callback.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone, UTC
from pathlib import Path
from typing import Any
import json
import uuid

from gateway.decision_cards import DecisionCard, DecisionCardStore
from hermes_constants import get_hermes_dir, get_hermes_home
from tools.clarify_tool import strip_recommended

CARD_LIFETIME = timedelta(days=1)
FINAL_CARD_PREFIX = "MATTERMOST_CHOICE_CARD\n"

def explicit_final_card(response: str) -> tuple[str, list[str]] | None:
    """Only a deliberate whole-answer envelope emits a card, never question-like prose."""
    if not isinstance(response, str) or not response.startswith(FINAL_CARD_PREFIX):
        return None
    try:
        data = json.loads(response[len(FINAL_CARD_PREFIX):])
    except (ValueError, TypeError):
        return None
    if not isinstance(data, dict) or set(data) != {"question", "choices"}:
        return None
    question, choices = data["question"], data["choices"]
    if (not isinstance(question, str) or not question.strip()
            or not isinstance(choices, list) or not 1 <= len(choices) <= 4
            or any(not isinstance(c, str) or not c.strip() for c in choices)):
        return None
    return question, choices


def store_for_home(home: str | Path | None = None) -> DecisionCardStore:
    directory = get_hermes_dir("decision-cards", "decision-cards", home=Path(home) if home else get_hermes_home())
    return DecisionCardStore(path=directory / "cards.json")


def completed_input_owner(source, message_id: str) -> str:
    """Same stable inbound identity as the gateway's turn preparation."""
    namespace = [source.platform.value, source.profile, source.scope_id,
                 source.chat_id, source.thread_id, str(message_id)]
    return str(uuid.uuid5(uuid.NAMESPACE_URL, json.dumps(namespace)))


def card_text(question: str, choices: list[str], *, card_id: str | None = None) -> str:
    return "\n".join([
        f"❓ {question}", *([f"Card: {card_id}"] if card_id else []),
        "", *(f"{n}. {label}" for n, label in enumerate(choices, 1)),
        "", "Other — reply to this card with your own answer or revised instructions.",
        "Reply with an option number or exact label. In an existing thread, prefix your reply "
        + (f"with '{card_id}:' to identify this card." if card_id else "with the card ID."),
        "A choice is not approval to bypass a command or broker gate.",
    ])


def register_card(*, home: str | Path, message_id: str, room_id: str, question: str,
                  choices: list[str], user_id: str, session_key: str, session_id: str,
                  thread_id: str | None, profile: str | None, clarify_id: str | None = None,
                  multi_select: bool = False, card_id: str | None = None,
                  origin_post_id: str | None = None,
                  origin_owner: str | None = None,
                  route_incarnation: str | None = None) -> DecisionCard:
    if not (message_id and room_id and user_id and session_key and session_id and question and choices):
        raise ValueError("Mattermost choice card requires an exact origin, owner and question")
    if len(choices) > 4 or len(card_text(question, choices, card_id=card_id)) > 4000:
        raise ValueError("Mattermost choice card must fit in one post with at most four options")
    return store_for_home(home).create(
        platform="mattermost", room_id=room_id, message_id=message_id,
        body=card_text(question, choices, card_id=card_id),
        actions={str(n): label for n, label in enumerate(choices, 1)},
        expires_at=(datetime.now(UTC) + CARD_LIFETIME).isoformat(),
        session_key=session_key, thread_id=thread_id,
        metadata={"kind": "mattermost_choice", "user_id": user_id, "session_id": session_id,
                  "route_incarnation": route_incarnation,
                  "question": question, "choices": list(choices), "profile": profile,
                  "clarify_id": clarify_id, "multi_select": bool(multi_select), "card_id": card_id,
                  "origin_post_id": origin_post_id, "origin_owner": origin_owner},
    )


def choice_value(card: DecisionCard, text: str, *, anchored: bool) -> str | None:
    """Canonical choice or verbatim amendment; free text requires a card anchor or Other prefix."""
    stripped = text.strip()
    card_id = card.metadata.get("card_id")
    if card_id and stripped.startswith(card_id + ":"):
        stripped = stripped[len(card_id) + 1:].strip()
        anchored = True
    if not stripped or stripped.startswith("/"):
        return None
    choices = card.metadata.get("choices") or []
    if card.metadata.get("multi_select"):
        from approval.clarify_gateway import _ClarifyEntry, _coerce_text_response_detailed
        entry = _ClarifyEntry("", card.session_key or "", card.metadata["question"], choices, True)
        value, _ = _coerce_text_response_detailed(entry, stripped)
        if value is not None:
            return value
    elif stripped.isdigit():
        idx = int(stripped) - 1
        return choices[idx] if 0 <= idx < len(choices) else None
    else:
        for label in choices:
            if strip_recommended(stripped).casefold() == strip_recommended(label).casefold():
                return label
    if anchored or (stripped.casefold().startswith("other:") and stripped[6:].strip()):
        return text  # amendments belong to the answer, not merely the selected label
    return None


def recovery_text(card: DecisionCard, answer: str) -> str:
    """A new user turn, not a fabricated tool result or a continuation of an expired waiter."""
    return ("Reply to the registered Mattermost question card (the original wait is no longer active).\n"
            f"Question: {card.metadata['question']}\n"
            + "Choices:\n" + "\n".join(f"{n}. {label}" for n, label in enumerate(card.metadata["choices"], 1))
            + f"\nOther/free-text was available.\nVerbatim user answer:\n{answer}\n"
            "Treat this as the user's answer in this conversation, not as a command approval or broker token.")


def origin_card(store: DecisionCardStore, *, room_id: str, thread_id: str | None,
                user_id: str, session_key: str, root_id: str | None,
                text: str) -> tuple[DecisionCard, bool] | None:
    """A root directly on the card or an exact selection in the card's origin."""
    card = store.get_by_message_id(root_id) if root_id else None
    if card is not None:
        if card.metadata.get("kind") != "mattermost_choice":
            return None
        anchored = True
    else:
        # Mattermost has one root per thread: a reply to a card posted inside an
        # existing thread carries the ORIGINAL root, not the card's post ID.
        # An explicit displayed ID disambiguates multiple cards in that thread.
        referenced = store.choice_by_reference(room_id=room_id, thread_id=thread_id,
                                                user_id=user_id, session_key=session_key, text=text)
        if referenced and not referenced.resolved and not store.is_expired(referenced):
            return referenced, True
        card = store.unique_for_origin(platform="mattermost", room_id=room_id,
                                       thread_id=thread_id, user_id=user_id, session_key=session_key)
        anchored = False
    if not card or card.platform != "mattermost" or card.room_id != room_id:
        return None
    same_thread = card.thread_id == thread_id or (anchored and not card.thread_id and thread_id == card.message_id)
    if (card.metadata.get("user_id") != user_id or card.session_key != session_key
            or not same_thread):
        return None
    if not anchored and choice_value(card, text, anchored=False) is None:
        return None
    return card, anchored
