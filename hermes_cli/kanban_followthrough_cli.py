"""CLI bindings for the existing durable follow-through policy."""
import json

from hermes_cli import kanban_db as kb
from hermes_cli import kanban_db_connect as kbc
from hermes_cli import kanban_followthrough as ft


def list_command(args):
    with kbc.connect_closing() as conn:
        if args.task_id:
            if kb.get_task(conn, args.task_id) is None:
                raise ValueError("Task does not exist")
            ids = [args.task_id]
        else:
            ids = ft.governed_task_ids(conn, ft.load_policy())
        rows = [dict(row, task_id=tid) for tid in ids
                for row in ft.open_obligations(conn, tid)]
    if args.json:
        print(json.dumps(rows, indent=2))
    elif rows:
        for row in rows:
            print(f"{row['task_id']} event={row['event_id']} "
                  f"kind={row.get('kind', '-')} exhausted={row.get('exhausted', False)}")
    else:
        print("No open follow-through obligations.")
    return 0


def ack_command(args):
    from agent.delegation_context import (
        is_delegated_child_context, is_delegated_child_process_context,
        owned_kanban_task,
    )
    from hermes_constants import get_hermes_home, profile_name_for_home

    if (is_delegated_child_context() or is_delegated_child_process_context()
            or owned_kanban_task()):
        raise PermissionError("Follow-through belongs to the coordinator, not a worker")
    if args.complete and (args.escalate or args.next_action or args.next_action_owner or args.next_check_at):
        raise ValueError("cannot combine --complete with a next action or escalation")
    owner = profile_name_for_home(get_hermes_home())
    if not owner:
        raise PermissionError("Cannot establish the calling profile")
    disposition = "completion" if args.complete else "escalation" if args.escalate else "next_action"
    next_owner = args.next_action_owner or (owner if args.escalate else None)
    next_action = args.next_action or args.escalate
    evidence = args.evidence
    if args.escalate:
        evidence += "\nEscalation: " + args.escalate
    with kbc.connect_closing() as conn:
        result = ft.acknowledge(
            conn, args.task_id, args.event, owner_profile=owner,
            evidence=evidence, disposition=disposition,
            next_action_owner=next_owner, next_action=next_action,
            next_check_at=args.next_check_at,
        )
    print(json.dumps(result, indent=2) if args.json else
          f"Acknowledged {args.task_id} event {args.event}: {disposition}")
    return 0
