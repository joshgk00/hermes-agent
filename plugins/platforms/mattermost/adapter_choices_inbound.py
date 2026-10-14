"""Choice-card reply ownership before normal Mattermost intake."""

def resolve_choice_thread(adapter, post, data, channel_id, sender_id, thread_id, replay_card):
    from plugins.platforms.mattermost.adapter import _CHANNEL_TYPE_MAP
    from plugins.platforms.mattermost.choice_cards import store_for_home
    root_card = None
    if post.get("root_id"):
        probe = adapter.build_source(chat_id=channel_id, chat_type=_CHANNEL_TYPE_MAP.get(
            data.get("channel_type", "O"), "channel"), user_id=sender_id, thread_id=thread_id)
        adapter._canonicalize(probe)
        if probe.profile_route_rejected:
            return thread_id, root_card, False
        runner = getattr(adapter, "gateway_runner", None)
        home = runner._resolve_profile_home_for_source(probe) if runner else None
        root_card = store_for_home(home).get_by_message_id(post["root_id"])
        if root_card and root_card.metadata.get("kind") == "mattermost_choice":
            if root_card.room_id != channel_id or root_card.metadata.get("user_id") != sender_id:
                return thread_id, root_card, False
            if root_card.resolved and not replay_card:
                return thread_id, root_card, False
            thread_id = root_card.thread_id
    return thread_id, root_card, True
