# Reviewed local artifact handoffs

A build/review child can finish without connecting to production. Do not interpret
the publication contract `local-only` as an infrastructure exemption: deployment
tasks also use that value.

When an independent review has approved an attached artifact, the orchestrator can
settle the local deliverable with:

```
hermes kanban --board BOARD accept-local-artifact TASK \
  --attachment-id ID --sha256 SHA256 --review-comment-id COMMENT_ID \
  --reason "This task delivers only reviewed local files; PARENT owns installation and live verification."
```

This is an explicit scope decision and acceptance, not a generic force-complete.
The command refuses workers/delegated children, active claims, non-local publication
contracts, missing/cross-task review records, unapproved or changed bytes, and
recorded infrastructure actions. It records the actor, reason, task fingerprint,
attachment, hash and reviewer; ordinary database completion still checks dependencies.
Later scope changes or recorded infrastructure activity invalidate local acceptance.

Use it only after assessing the complete local deliverable and its independent
review. A hash proves artifact identity, not runtime correctness. Keep production
installation, backup, executable recovery and live verification in the authorized
parent. Never fabricate a live observation to close a local-only build task.
The parent's existing user authorization carries forward for covered routine
installation and recovery; README boilerplate does not require renewed approval.
Missing capability is still a prerequisite, not permission to bypass an access control.

Chief owns the transition from local acceptance to installation/readback and
resuming the parent; do not leave a reviewed artifact waiting for the user to make
an internal task-classification choice. Use the existing subscriptions and task
events, not a new controller or duplicate task.
