from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone, UTC
from pathlib import Path
from typing import Any
import json
import os
import re
import tempfile
import threading
import uuid

from hermes_constants import get_hermes_dir

DEFAULT_ACTIONS = {
    "✅": "approve",
    "❌": "deny",
    "🗑️": "close",
    "🗑": "close",
}

_DECISION_ID_RE = re.compile(r"(?im)^Decision(?:\s+ID)?:\s*`?([A-Za-z0-9_.:-]+)`?\s*$")


def extract_decision_id(body: str) -> str | None:
    """Extract a decision ID from a decision-card body."""
    match = _DECISION_ID_RE.search(body or "")
    return match.group(1) if match else None


def default_expiry_iso(days: int | None) -> str | None:
    """Return an ISO expiry timestamp days from now, or None for no expiry."""
    if days is None or days <= 0:
        return None
    from datetime import timedelta

    return (datetime.now(UTC) + timedelta(days=days)).isoformat()


@dataclass
class DecisionCard:
    decision_id: str
    platform: str
    room_id: str
    message_id: str
    body: str
    actions: dict[str, str] = field(default_factory=lambda: dict(DEFAULT_ACTIONS))
    created_at: str = field(default_factory=lambda: datetime.now(UTC).isoformat())
    expires_at: str | None = None
    session_key: str | None = None
    thread_id: str | None = None
    created_by: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)
    resolved: bool = False
    resolved_at: str | None = None
    resolved_by: str | None = None
    resolved_action: str | None = None


class DecisionCardStore:
    def __init__(self, path: Path | None = None):
        base = get_hermes_dir("decision-cards", "decision-cards")
        self.path = path or (base / "cards.json")
        self.audit_path = self.path.parent / "audit.jsonl" if path else base / "audit.jsonl"
        self.lock_path = self.path.with_suffix(self.path.suffix + ".lock")
        self._thread_lock = threading.RLock()
        self.path.parent.mkdir(parents=True, exist_ok=True)

    @contextmanager
    def _exclusive(self):
        """Serialize read-modify-write operations across threads/processes."""
        import fcntl
        with self._thread_lock:
            with self.lock_path.open("a+") as lock_file:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
                try:
                    yield
                finally:
                    fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)

    def create(
        self,
        *,
        platform: str,
        room_id: str,
        message_id: str,
        body: str,
        actions: dict[str, str] | None = None,
        decision_id: str | None = None,
        expires_at: str | None = None,
        session_key: str | None = None,
        thread_id: str | None = None,
        created_by: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> DecisionCard:
        card = DecisionCard(
            decision_id=decision_id or f"D-{uuid.uuid4().hex[:12]}",
            platform=platform,
            room_id=room_id,
            message_id=message_id,
            body=body,
            actions=actions or dict(DEFAULT_ACTIONS),
            expires_at=expires_at,
            session_key=session_key,
            thread_id=thread_id,
            created_by=created_by,
            metadata=metadata or {},
        )
        with self._exclusive():
            cards = self._load()
            cards[message_id] = self._to_dict(card)
            self._save(cards)
        return card

    def get_by_message_id(self, message_id: str) -> DecisionCard | None:
        raw = self._load().get(message_id)
        return self._from_dict(raw) if raw else None

    def get_by_decision_id(self, decision_id: str) -> DecisionCard | None:
        for raw in self._load().values():
            if raw.get("decision_id") == decision_id:
                return self._from_dict(raw)
        return None

    def unique_for_origin(self, *, platform: str, room_id: str, thread_id: str | None,
                          user_id: str, session_key: str) -> DecisionCard | None:
        """Only an unambiguous registered card may accept unanchored text (including replays)."""
        candidates = self.cards_for_origin(platform=platform, room_id=room_id, thread_id=thread_id,
                                           user_id=user_id, session_key=session_key)
        # A bare "2" in a room with two live cards cannot identify which question
        # it answered. A reply rooted on a card remains unambiguous.
        return candidates[0] if len(candidates) == 1 else None

    def cards_for_origin(self, *, platform: str, room_id: str, thread_id: str | None,
                         user_id: str, session_key: str) -> list[DecisionCard]:
        # Foreign legacy rows may predate the dataclass schema; never hydrate them.
        matches = (self._from_dict(raw) for raw in self._load().values()
                   if raw.get("platform") == platform)
        return [c for c in matches if c.room_id == room_id
                and c.thread_id == thread_id and c.session_key == session_key
                and c.metadata.get("user_id") == user_id
                and c.metadata.get("kind") == "mattermost_choice" and not self.is_expired(c)
                and not c.resolved]

    def choice_by_reference(self, *, room_id: str, thread_id: str | None,
                            user_id: str, session_key: str, text: str) -> DecisionCard | None:
        """Find a displayed card ID including resolved cards (so repeats stay inert)."""
        for raw in self._load().values():
            meta = raw.get("metadata", {})
            if (raw.get("platform") == "mattermost" and raw.get("room_id") == room_id
                    and raw.get("thread_id") == thread_id and raw.get("session_key") == session_key
                    and meta.get("user_id") == user_id and meta.get("kind") == "mattermost_choice"
                    and meta.get("card_id") and text.startswith(meta["card_id"] + ":")):
                return self._from_dict(raw)
        return None

    def resolve(self, message_id: str, *, action: str, user_id: str) -> DecisionCard | None:
        """Atomically claim an unresolved card; only the winner gets a card."""
        with self._exclusive():
            cards = self._load()
            raw = cards.get(message_id)
            if not raw:
                return None
            card = self._from_dict(raw)
            if self.is_expired(card):
                self._audit({
                    "ts": datetime.now(UTC).isoformat(),
                    "event": "decision_expired",
                    "message_id": message_id,
                    "decision_id": card.decision_id,
                    "action": action,
                    "user_id": user_id,
                })
                return None
            if raw.get("resolved"):
                return None
            now = datetime.now(UTC).isoformat()
            raw.update({
                "resolved": True,
                "resolved_at": now,
                "resolved_by": user_id,
                "resolved_action": action,
            })
            cards[message_id] = raw
            self._save(cards)
            self._audit({
                "ts": now,
                "event": "decision_resolved",
                "message_id": message_id,
                "decision_id": raw.get("decision_id"),
                "action": action,
                "user_id": user_id,
            })
            return self._from_dict(raw)

    def claim_choice_answer(self, message_id: str, *, action: str, user_id: str,
                            answer_post: dict[str, Any], channel_type: str) -> DecisionCard | None:
        """Persist the winning wire reply before handing it to a waiter or a new turn."""
        with self._exclusive():
            cards = self._load()
            raw = cards.get(message_id)
            if not raw:
                return None
            card = self._from_dict(raw)
            if self.is_expired(card) or card.resolved or card.metadata.get("user_id") != user_id:
                return None
            now = datetime.now(UTC).isoformat()
            raw.update(resolved=True, resolved_at=now, resolved_by=user_id, resolved_action=action)
            raw.setdefault("metadata", {})["pending_answer"] = {
                "post": answer_post, "channel_type": channel_type, "admitted": False,
            }
            self._save(cards)
            self._audit({"ts": now, "event": "decision_resolved", "message_id": message_id,
                         "decision_id": raw.get("decision_id"), "action": action, "user_id": user_id})
            return self._from_dict(raw)

    def prepare_choice_reset(self, message_id: str, *, session_key: str,
                             session_id: str, route_incarnation: str,
                             answer_post_id: str, next_session_id: str,
                             next_route_incarnation: str) -> bool:
        """Bind one pending answer to an auto-reset route before routing rotates."""
        with self._exclusive():
            cards = self._load()
            raw = cards.get(message_id)
            meta = (raw or {}).get("metadata", {})
            pending = meta.get("pending_answer") or {}
            if (not raw or not raw.get("resolved") or raw.get("session_key") != session_key
                    or meta.get("kind") != "mattermost_choice"
                    or not (route_incarnation and (
                        route_incarnation == meta.get("route_incarnation")
                        or (session_id, route_incarnation) == (
                            pending.get("reset_session_id"), pending.get("reset_route_incarnation"))))
                    or pending.get("admitted") is not False
                    or pending.get("post", {}).get("id") != answer_post_id):
                return False
            pending["reset_session_id"] = next_session_id
            pending["reset_route_incarnation"] = next_route_incarnation
            self._save(cards)
            self._audit({"ts": datetime.now(UTC).isoformat(),
                         "event": "choice_answer_auto_reset_prepared", "message_id": message_id,
                         "answer_post_id": answer_post_id, "next_session_id": next_session_id})
            return True

    def pending_choice_waiter_for_turn(self, session_key: str, route_incarnation: str,
                                       origin_post_id: str | None) -> tuple[str, str] | None:
        """Identify only the answered waiter belonging to this original turn."""
        if not origin_post_id:
            return None
        for card in self.pending_choice_answers():
            meta = card.metadata
            pending = meta["pending_answer"]
            if (card.session_key == session_key and route_incarnation
                    and meta.get("route_incarnation") == route_incarnation
                    and meta.get("origin_post_id") == origin_post_id and meta.get("clarify_id")
                    and pending.get("post", {}).get("id")):
                return card.message_id, pending["post"]["id"]
        return None

    def acknowledge_choice_answer(self, message_id: str, answer_post_id: str) -> bool:
        """Only the same accepted wire post can retire a pending recovery."""
        with self._exclusive():
            cards = self._load()
            raw = cards.get(message_id)
            pending = (raw or {}).get("metadata", {}).get("pending_answer")
            if not pending or pending.get("post", {}).get("id") != answer_post_id:
                return False
            pending["admitted"] = True
            self._save(cards)
            self._audit({"ts": datetime.now(UTC).isoformat(),
                         "event": "choice_answer_admitted", "message_id": message_id,
                         "answer_post_id": answer_post_id})
            return True

    def acknowledge_completed_choice_waiters(self, session_key: str, session_id: str,
                                             origin_post_id: str | None,
                                             route_incarnation: str | None = None) -> int:
        """Retire answers consumed by a successfully persisted original agent turn."""
        with self._exclusive():
            cards = self._load()
            completed = []
            for message_id, raw in cards.items():
                meta = raw.get("metadata", {})
                pending = meta.get("pending_answer") or {}
                if (raw.get("session_key") == session_key and meta.get("session_id") == session_id
                        and (route_incarnation is None or meta.get("route_incarnation") == route_incarnation)
                        and meta.get("kind") == "mattermost_choice" and meta.get("clarify_id")
                        and origin_post_id and meta.get("origin_post_id") == origin_post_id
                        and pending.get("admitted") is False):
                    pending["admitted"] = True
                    completed.append((message_id, pending.get("post", {}).get("id")))
            if completed:
                self._save(cards)
                for message_id, post_id in completed:
                    self._audit({"ts": datetime.now(UTC).isoformat(),
                                 "event": "choice_answer_admitted", "message_id": message_id,
                                 "answer_post_id": post_id})
            return len(completed)

    def pending_choice_answers(self) -> list[DecisionCard]:
        return [self._from_dict(raw) for raw in self._load().values()
                if raw.get("metadata", {}).get("kind") == "mattermost_choice"
                and raw.get("metadata", {}).get("pending_answer", {}).get("admitted") is False]

    def choice_answer_post_recorded(self, *, room_id: str, session_key: str,
                                    user_id: str, answer_post_id: str) -> bool:
        return any(c.get("room_id") == room_id and c.get("session_key") == session_key
                   and c.get("metadata", {}).get("user_id") == user_id
                   and c.get("metadata", {}).get("kind") == "mattermost_choice"
                   and c.get("metadata", {}).get("pending_answer", {}).get("post", {}).get("id") == answer_post_id
                   for c in self._load().values())

    def is_expired(self, card: DecisionCard) -> bool:
        if not card.expires_at:
            return False
        try:
            expires = datetime.fromisoformat(card.expires_at)
            if expires.tzinfo is None:
                expires = expires.replace(tzinfo=UTC)
        except ValueError:
            return False
        return expires <= datetime.now(UTC)

    def _load(self) -> dict[str, Any]:
        if not self.path.exists():
            return {}
        try:
            return json.loads(self.path.read_text(encoding="utf-8-sig"))
        except json.JSONDecodeError:
            return {}

    def _save(self, data: dict[str, Any]) -> None:
        fd, tmp = tempfile.mkstemp(dir=str(self.path.parent), prefix="cards.", suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2, sort_keys=True)
            os.replace(tmp, self.path)
        finally:
            if os.path.exists(tmp):
                os.unlink(tmp)

    def _audit(self, row: dict[str, Any]) -> None:
        self.audit_path.parent.mkdir(parents=True, exist_ok=True)
        with self.audit_path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(row, sort_keys=True) + "\n")

    def _to_dict(self, card: DecisionCard) -> dict[str, Any]:
        return card.__dict__.copy()

    def _from_dict(self, raw: dict[str, Any]) -> DecisionCard:
        return DecisionCard(**raw)
