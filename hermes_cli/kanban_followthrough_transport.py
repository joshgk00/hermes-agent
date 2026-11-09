"""Small fail-closed transport checks for Kanban follow-through."""
from __future__ import annotations

import json
import re
import sqlite3
import unicodedata
from pathlib import Path

_PROFILE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")


def _lookup(profile: str, session_id: str):
    """Read only the session ownership stamp from an existing profile DB."""
    from hermes_cli.profiles import get_profile_dir

    db = Path(get_profile_dir(profile)) / "state.db"
    if not db.is_file():
        return None
    conn = None
    try:
        conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA query_only=ON")
        return conn.execute(
            "SELECT id, profile_name FROM sessions WHERE id = ? LIMIT 1",
            (session_id,),
        ).fetchone()
    except (OSError, sqlite3.Error):
        return None
    finally:
        if conn is not None:
            conn.close()


def valid_api_origin(origin, lookup=None) -> bool:
    if not isinstance(origin, dict) or origin.get("platform") != "api_server":
        return False
    profile, sid = origin.get("notifier_profile"), origin.get("chat_id")
    if not isinstance(profile, str) or not _PROFILE.fullmatch(profile):
        return False
    if not isinstance(sid, str) or not sid or len(sid) > 256:
        return False
    if any(unicodedata.category(ch) == "Cc" for ch in sid):
        return False
    if origin.get("thread_id") not in (None, ""):
        return False
    try:
        row = (lookup or _lookup)(profile, sid)
    except (OSError, sqlite3.Error, ValueError):
        return False
    if row is None:
        return False
    try:
        return row["profile_name"] == profile and row["id"] == sid
    except (TypeError, KeyError, IndexError):
        return False


def approvals_only(sub) -> bool:
    metadata = sub.get("delivery_metadata") if isinstance(sub, dict) else None
    if isinstance(metadata, str):
        try:
            metadata = json.loads(metadata)
        except (TypeError, ValueError):
            return False
    return isinstance(metadata, dict) and metadata.get("kanban_approvals_only") is True
