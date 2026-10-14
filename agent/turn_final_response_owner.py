"""Persist the gateway input owner alongside a completed assistant response."""

def append_completed_response(agent, messages, final_msg):
    if owner := getattr(agent, "_gateway_input_owner", None):
        final_msg["display_metadata"] = {
            **(final_msg.get("display_metadata") or {}), "gateway_completed_input_owner": owner,
        }

    from agent.turn_final_response import append_message
    append_message(messages, final_msg)
