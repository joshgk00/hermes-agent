"""Retained topic implementations; facade seams stay late-bound."""
from __future__ import annotations
from pathlib import Path as _Path
from typing import Optional, TYPE_CHECKING

if TYPE_CHECKING:
    from hermes_cli.kanban_db import Task

def _default_spawn(task: Task, workspace: str, *, board: Optional[str] = None) -> Optional[int]:
    """Fire-and-forget ``hermes -p <profile> chat -q ...`` subprocess.

    Returns the child's PID so the dispatcher can detect crashes before the
    claim TTL expires; completion is still observed via the worker's own
    ``complete`` / ``block`` transitions. ``board`` pins the child's
    ``HERMES_KANBAN_DB`` / ``HERMES_KANBAN_BOARD`` / workspaces_root to the
    board the task was claimed from, so workers cannot see other boards.
    """
    import hermes_cli.kanban_db_dispatch as _retained_facade
    if not task.assignee:
        raise ValueError(f"task {task.id} has no assignee")
    from hermes_cli.kanban_worker_preflight import refuse_unresolved_model
    refuse_unresolved_model(task, workspace, board)  # raises before a worker exists when no model can

    from hermes_cli.profiles import normalize_profile_name, resolve_profile_env

    profile_arg = normalize_profile_name(task.assignee)

    from agent.secret_scope import is_multiplex_active
    from hermes_cli.kanban_worker_env import worker_client_env
    from terminal_backends.local import _is_routed_home, build_subprocess_env, strip_launch_profile_env

    try:
        profile_home = resolve_profile_env(profile_arg)
    except FileNotFoundError:
        # No profile dir (isolated test fixtures) — the CLI resolves it from
        # HERMES_PROFILE (set below) instead.
        profile_home = None

    # Scrub for a ROUTED home, not only under multiplex: the authority test is "does this worker act
    # for another profile", exactly as served_profile_child_env decides it (tools/environments/local.py).
    # Gating on the gateway-wide flag left B's worker inheriting the dispatcher's own OPENAI_API_KEY and
    # systemd-injected tokens on every single-profile host.
    routed = bool(profile_home) and _is_routed_home(profile_home)
    # build_subprocess_env's secret scrub resolves terminal.env_passthrough vars through get_secret(),
    # which without a bound scope reads the LAUNCH profile's ambient environment for a worker spawned
    # on B's behalf (and raises under multiplex) — so bind B's secret scope around the build.
    with (_retained_facade._worker_profile_scope(profile_home) if profile_home
          else _retained_facade.contextlib.nullcontext()):
        env = build_subprocess_env(
            scrub_secrets=is_multiplex_active() or routed,
            inherit_profile_home=True,
        )
    if routed:
        env = worker_client_env(env, profile_home)
    from hermes_cli import kanban_db_connect
    from hermes_cli.infrastructure_reliability import is_enrolled

    with kanban_db_connect.connect_closing(board=board) as conn:
        enrolled = is_enrolled(conn, task.id)
    infra_runtime_env = (
        {key: value for key, value in env.items() if key in _retained_facade._INFRA_WORKER_RUNTIME_ENV}
        if enrolled else None
    )
    # The dispatcher is detached from every conversation; its worker must never
    # inherit routing mirrored by a previous gateway turn.
    from gateway.session_context import _VAR_MAP
    for key in _VAR_MAP:
        env.pop(key, None)

    # Inject HERMES_HOME so the worker reads the profile-scoped config.yaml:
    # without it the child's get_hermes_home() falls back to the DEFAULT
    # profile root because `hermes -p` applies its override before
    # hermes_constants is imported.
    if profile_home:
        # A multiplexer dispatching for another profile must not hand it the launch
        # profile's .env settings / TERMINAL_* policy — a standalone dispatcher never would.
        strip_launch_profile_env(env, profile_home)
    if infra_runtime_env is not None:
        # Infrastructure workers get only the fixed runtime allowlist captured
        # before profile-residue stripping; task/profile routing is rebuilt below.
        env = infra_runtime_env
    if profile_home:
        env["HERMES_HOME"] = profile_home
    if task.tenant:
        env["HERMES_TENANT"] = task.tenant
    env["HERMES_KANBAN_TASK"] = task.id
    env["HERMES_KANBAN_WORKSPACE"] = workspace
    # Tag the session `kanban` so session-browsing surfaces filter it out by
    # source instead of rendering one sidebar row per attempt.
    env["HERMES_SESSION_SOURCE"] = "kanban"
    # TERMINAL_CWD takes precedence over process cwd in file_tools and
    # build_context_files_prompt; without it relative writes land in the gateway
    # user's home and workers load the gateway's AGENTS.md. file_tools rejects
    # relative / sentinel values, so only set a real absolute directory.
    # Pin TERMINAL_CWD to the task's workspace so the worker's file tools and context-file loader anchor on
    # the workspace, not whatever cwd the dispatching gateway happened to export. The worker subprocess is
    # already launched with cwd=workspace, but TERMINAL_CWD takes precedence over the process cwd in both
    # file_tools._resolve_base_dir (#41312 — relative write_file paths were landing in the gateway user's
    # home) and build_context_files_prompt (#34619 — workers loaded the dispatching gateway's AGENTS.md
    # instead of the task's). Setting it to the workspace fixes both: the workspace is where the task's work
    # actually happens.
    if workspace and _retained_facade.os.path.isabs(workspace) and _retained_facade.os.path.isdir(workspace):
        env["TERMINAL_CWD"] = workspace
    if task.branch_name:
        env["HERMES_KANBAN_BRANCH"] = task.branch_name
    if task.current_run_id is not None:
        env["HERMES_KANBAN_RUN_ID"] = str(task.current_run_id)
    if task.claim_lock:
        env["HERMES_KANBAN_CLAIM_LOCK"] = task.claim_lock
    # Goal-loop mode (Ralph-style /goal judge loop in cli.py quiet-mode path).
    # Only set when enabled so non-goal tasks keep a clean env.
    if task.goal_mode:
        env["HERMES_KANBAN_GOAL_MODE"] = "1"
        if task.goal_max_turns is not None:
            env["HERMES_KANBAN_GOAL_MAX_TURNS"] = str(int(task.goal_max_turns))
    for var in ("TERMINAL_TIMEOUT", "TERMINAL_MAX_FOREGROUND_TIMEOUT"):
        override = _retained_facade._worker_terminal_timeout_env(task.max_runtime_seconds, env.get(var))
        if override is not None:
            env[var] = override
    # Pin the board DB + workspaces root so the worker's kanban paths still
    # match after `hermes -p` rewrites HERMES_HOME (symlink / Docker layouts).
    env["HERMES_KANBAN_DB"] = str(_retained_facade._kb.kanban_db_path(board=board))
    env["HERMES_KANBAN_WORKSPACES_ROOT"] = str(_retained_facade._kb.workspaces_root(board=board))
    _retained_facade._retag_legacy_worker_sessions(env["HERMES_KANBAN_WORKSPACES_ROOT"])
    # Board slug — defense-in-depth pin if a path is resolved without the
    # DB / workspaces env vars.
    env["HERMES_KANBAN_BOARD"] = _retained_facade._kb._normalize_board_slug(board) or _retained_facade._kb.get_current_board()
    # kanban_comment reads HERMES_PROFILE for its default author; `-p` alone
    # doesn't set the env var.
    env["HERMES_PROFILE"] = profile_arg
    # This is the grant boundary: the dispatcher assigned this new worker's task.
    from agent.delegation_context import DELEGATED_CHILD_ENV_MARKER
    env.pop(DELEGATED_CHILD_ENV_MARKER, None)
    # `--cli` is the highest-precedence TUI override; dropping HERMES_TUI covers
    # older hermes builds on PATH that predate the flag's precedence.
    env.pop("HERMES_TUI", None)

    cmd = _retained_facade._worker_argv(task, profile_arg, env.get("HERMES_HOME"))
    # The worker is `-m hermes_cli.kanban_worker_client` with no console-script bootstrap, and the scrub
    # above strips our PYTHONPATH entries, so a PYTHONPATH-launched dispatcher's child died on
    # `No module named 'hermes_cli'` (#112729). Pinned last, after every other env decision.
    from cron.scheduler_worker_env import anchor_pythonpath, pin_hermes_tree_on_pythonpath
    from hermes_cli._startup_fast import project_root_str
    env = anchor_pythonpath(pin_hermes_tree_on_pythonpath(env, _Path(project_root_str())))
    # A worker spawned by a managed systemd gateway must leave the gateway's
    # cgroup before startup; otherwise restarting the service kills the worker
    # that is performing the handoff.
    cmd = _retained_facade._restart_safe_worker_argv(task, cmd)
    from gateway.systemd_scope import systemd_user_bus_env
    env = systemd_user_bus_env(env)
    log_f = _retained_facade._open_worker_log(task, board)
    try:
        proc = _retained_facade.subprocess.Popen(
            cmd,
            cwd=workspace if _retained_facade.os.path.isdir(workspace) else None,
            stdin=_retained_facade.subprocess.DEVNULL,
            stdout=log_f,
            stderr=_retained_facade.subprocess.STDOUT,
            env=env,
            start_new_session=True,  # detached-spawn: ok — restart-safe kanban worker, must survive the dispatcher
            creationflags=_retained_facade.subprocess.CREATE_NO_WINDOW if _retained_facade._kb._IS_WINDOWS else 0,
        )
    except FileNotFoundError:
        log_f.close()
        raise RuntimeError(
            "`hermes` executable not found on PATH. "
            "Install Hermes Agent or activate its venv before running the kanban dispatcher."
        )
    # Intentionally NOT closing log_f: the child keeps writing after return;
    # the OS-level FD stays open in the child until it exits.
    if _retained_facade._kb._IS_WINDOWS:
        _retained_facade._live_worker_procs[proc.pid] = proc
    return proc.pid
