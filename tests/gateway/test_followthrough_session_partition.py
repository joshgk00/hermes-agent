"""Behavior coverage for isolated internal follow-through sessions."""

from gateway.config import Platform
from gateway.session import SessionSource, build_session_key


def test_followthrough_partition_changes_only_session_identity_and_serializes():
    ordinary = SessionSource(
        platform=Platform.MATTERMOST,
        chat_id="canonical-chat",
        chat_type="thread",
        thread_id="canonical-thread",
        user_id="canonical-user",
        profile="chief-of-staff",
    )
    internal = SessionSource.from_dict({
        **ordinary.to_dict(),
        "session_partition": "kanban-followthrough:operations:t_123",
    })

    ordinary_key = build_session_key(ordinary, profile=ordinary.profile)
    internal_key = build_session_key(internal, profile=internal.profile)
    assert internal_key != ordinary_key
    assert internal_key.startswith(ordinary_key + ":internal:")
    assert build_session_key(SessionSource.from_dict(internal.to_dict()),
                             profile=internal.profile) == internal_key
    assert internal.to_dict()["session_partition"] == internal.session_partition
    assert (internal.platform, internal.chat_id, internal.thread_id,
            internal.user_id, internal.profile) == (
        ordinary.platform, ordinary.chat_id, ordinary.thread_id,
        ordinary.user_id, ordinary.profile,
    )


def test_distinct_tasks_partition_but_same_task_reuses_cache_identity():
    base = dict(platform=Platform.MATTERMOST, chat_id="chat", profile="chief-of-staff")
    first = SessionSource(**base, session_partition="kanban-followthrough:ops:t_one")
    repeated = SessionSource(**base, session_partition="kanban-followthrough:ops:t_one")
    second = SessionSource(**base, session_partition="kanban-followthrough:ops:t_two")
    assert build_session_key(first, profile=first.profile) == build_session_key(
        repeated, profile=repeated.profile,
    )
    assert build_session_key(first, profile=first.profile) != build_session_key(
        second, profile=second.profile,
    )
