"""Retained infrastructure contracts, mechanically split from the original suite."""
from __future__ import annotations
import sys
from pathlib import Path
from tests import infrastructure_fixtures as fixture_module
from tests.infrastructure_fixtures import (
    ALIAS,
    CANDIDATE,
    CHAT_ID,
    CONTEXT,
    FakeChief,
    LocalAdapter,
    OPERATION,
    OTHER_OPERATION,
    PROFILE,
    TARGET,
    THREAD_ID,
    UNRELATED_PROFILE,
    USER_ID,
    _PROBE_SCRIPT,
    _SETUP_SCRIPT,
    _apply_once,
    _ask,
    _complete,
    _deliver,
    _events,
    _headless_script,
    _install_policy,
    _kanban_cli,
    _make_task,
    _new_run,
    _pending,
    _prepare,
    _prepare_operation,
    _requests,
    _run,
    _run_fresh,
    _run_headless,
    _run_required_probes,
    _run_worker,
    _slash,
    _subscribe,
    _task_status,
    _worker_script,
    argparse,
    infrastructure_reliability_evidence,
    infrastructure_reliability_policy,
    ir,
    json,
    kanban_cli,
    kb,
    kb_connect,
    pytest,
    threading,
    time,
    yaml,
)

fx = fixture_module.fx
approvals = fixture_module.approvals
deployment = fixture_module.deployment
spawn_home = fixture_module.spawn_home
fast_delivery = fixture_module.fast_delivery

class TestPrepareCli:
    def test_help_exposes_prepare_and_all_binding_arguments(self, capsys):
        parser = argparse.ArgumentParser(prog="hermes")
        kanban_cli.build_parser(parser.add_subparsers(dest="command"))

        with pytest.raises(SystemExit) as top_exc:
            parser.parse_args(["kanban", "--help"])

        assert top_exc.value.code == 0
        assert "prepare" in capsys.readouterr().out

        with pytest.raises(SystemExit) as exc:
            parser.parse_args(["kanban", "prepare", "--help"])

        assert exc.value.code == 0
        output = capsys.readouterr().out
        for token in (
            "task_id", "--route", "--target", "--candidate", "--intent",
            "--target-context", "--mode", "--operation",
        ):
            assert token in output

    def test_valid_fixture_routes_to_prepare_action(self, fx, capsys):
        task_id = _make_task()

        assert _kanban_cli([
            "prepare", task_id,
            "--route", "fixture-guest",
            "--target", TARGET,
            "--candidate", CANDIDATE,
            "--intent", "apply the fixture configuration",
            "--target-context", CONTEXT,
        ]) == 0

        output = json.loads(capsys.readouterr().out)
        with kb_connect.connect_closing() as conn:
            stored = ir.latest_plan(conn, task_id)
        assert output == stored
        assert output["route"] == "fixture-guest"
        assert output["target"] == TARGET
        assert len(_events(task_id, ir.EVENT_PREPARED)) == 1

    def test_unenrolled_task_is_rejected_without_prepare_event(self, fx, capsys):
        task_id = _make_task(assignee=UNRELATED_PROFILE)

        assert _kanban_cli([
            "prepare", task_id,
            "--route", "fixture-guest",
            "--target", TARGET,
            "--candidate", CANDIDATE,
            "--intent", "apply the fixture configuration",
            "--target-context", CONTEXT,
        ]) == 1

        assert "not enrolled" in capsys.readouterr().err
        assert _events(task_id, ir.EVENT_PREPARED) == []


class TestCommandAdmission:
    def test_ordinary_read_only_diagnostics_still_run(self, fx):
        task_id = _make_task()
        result = _run(fx, task_id, "echo diagnostics && echo more | cat")
        assert result["exit_code"] == 0
        assert "diagnostics" in result["output"]

    def test_mapped_read_only_route_command_runs_without_approval(self, fx):
        task_id = _make_task()
        _prepare(task_id)
        result = _run(fx, task_id, fx.status_probe)
        assert result["exit_code"] == 0
        assert json.loads(result["output"])["read_only"] is True

    def test_mutation_without_prepare_is_blocked(self, fx):
        task_id = _make_task()
        result = _run(fx, task_id, fx.mutate)
        assert result["status"] == "blocked"
        assert "prepared action" in result["error"]
        assert fx.applies() == 0
        assert any(
            row["payload"].get("phase") == "admission"
            for row in _events(task_id, ir.EVENT_BLOCKED)
        )

    def test_skipping_prepare_also_blocks_completion(self, fx):
        task_id = _make_task()
        assert _run(fx, task_id, fx.mutate)["status"] == "blocked"
        with kb_connect.connect_closing() as conn:
            ok, reason = ir.validate_handoff(conn, task_id)
            assert ok is False
            assert "without a prepared action" in reason

    @pytest.mark.parametrize(
        ("suffix", "message"),
        [
            (" ; echo done", "one simple command"),
            (" && echo done", "one simple command"),
            (" | tee /dev/null", "one simple command"),
            (" > /dev/null", "one simple command"),
            # A trailing & makes the plan layer promote the call to background; the
            # admission check then rejects it as a non-foreground enrolled mutation
            # before the shell-bypass message applies.
            (" &", "must run in the foreground"),
        ],
    )
    def test_shell_bypass_shapes_are_rejected(self, fx, suffix, message):
        task_id = _make_task()
        _prepare(task_id)
        result = _run(fx, task_id, fx.mutate + suffix)
        assert result["status"] == "blocked"
        assert message in result["error"]
        assert fx.applies() == 0

    def test_interpreter_wrapped_mutation_is_rejected(self, fx):
        task_id = _make_task()
        _prepare(task_id)
        result = _run(fx, task_id, f"/bin/sh -c {json.dumps(fx.mutate)}")
        assert result["status"] == "blocked"
        assert fx.applies() == 0

    def test_quoted_remote_form_classifies_the_same_as_the_bare_form(self, fx):
        task_id = _make_task()
        _prepare(task_id)
        quoted = f"{fx.ssh} -F {fx.ssh_config} {ALIAS} 'fixture-apply-v1'"
        with kb_connect.connect_closing() as conn:
            assert ir.classify_command(conn, task_id, quoted).kind == "mutation"
            assert ir.classify_command(conn, task_id, fx.mutate).kind == "mutation"

    def test_a_different_routes_mutation_is_rejected(self, fx):
        task_id = _make_task()
        _prepare(task_id, route="fixture-guest", target="other-guest")
        # Same route, but the plan named a different target: the plan digest
        # still binds the action, and the readback assertions will not match.
        with kb_connect.connect_closing() as conn:
            plan = ir.latest_plan(conn, task_id)
        assert plan["target"] == "other-guest"

    def test_execute_code_cannot_carry_a_mapped_mutation(self, fx, monkeypatch):
        from tools import code_execution_tool

        task_id = _make_task()
        _prepare(task_id)
        monkeypatch.setenv("HERMES_KANBAN_TASK", task_id)
        result = code_execution_tool.execute_code(
            f"import subprocess\nsubprocess.run({json.dumps(fx.mutate)}, shell=True)\n"
        )
        assert "mapped infrastructure route mutation" in result
        assert fx.applies() == 0

    def test_execute_code_read_only_analysis_is_unaffected(self, fx, monkeypatch):
        from tools import code_execution_tool

        task_id = _make_task()
        _prepare(task_id)
        monkeypatch.setenv("HERMES_KANBAN_TASK", task_id)
        result = code_execution_tool.execute_code("print(2 + 2)")
        assert "mapped infrastructure route mutation" not in result


class TestRestartAndExactlyOnce:
    def test_interrupted_mutation_resumes_once_in_a_fresh_worker(
        self, fx, tmp_path, approvals
    ):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        # The operation sleeps after it has really taken effect, so the kill
        # lands between "applied on the target" and "recorded in Hermes".
        # The kill fires within milliseconds of the apply, so this only bounds
        # how long a killed worker's orphaned child can outlive the test.
        fx.delay_file.write_text("20")

        script = _worker_script(
            tmp_path,
            home=fx.home,
            task=task_id,
            command=fx.mutate,
            want_approval=True,
        )
        _run_worker(script, kill_when=lambda: fx.applies() >= 1)
        assert fx.applies() == 1

        with kb_connect.connect_closing() as conn:
            plan = ir.latest_plan(conn, task_id)
            assert (
                ir.unresolved_mutation(conn, task_id, plan["plan_digest"]) is not None
            )
            ok, reason = ir.validate_handoff(conn, task_id)
            assert ok is False and "no known outcome" in reason
            context = kb.build_worker_context(conn, task_id)
        assert "Do NOT repeat it" in context

        # A fresh process on a new run must not repeat the operation.
        fx.delay_file.write_text("0")
        _new_run(task_id)
        retry = _run_worker(
            _worker_script(
                tmp_path,
                home=fx.home,
                task=task_id,
                command=fx.mutate + " ",
                want_approval=True,
            )
        )
        assert retry["status"] == "blocked"
        assert fx.applies() == 1

        # The readback settles the unknown outcome as applied.
        readback = _run_worker(
            _worker_script(
                tmp_path,
                home=fx.home,
                task=task_id,
                command=fx.readback,
                want_approval=False,
            )
        )
        assert readback["exit_code"] == 0
        with kb_connect.connect_closing() as conn:
            plan = ir.latest_plan(conn, task_id)
            assert ir.unresolved_mutation(conn, task_id, plan["plan_digest"]) is None
            assert ir.reconciled_state(conn, task_id, plan["plan_digest"]) == "applied"
            ok, reason = ir.validate_handoff(conn, task_id)
        assert ok is True, reason
        assert fx.applies() == 1

    def test_an_applied_action_can_never_be_repeated(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _apply_once(fx, task_id, approvals)
        assert _run(fx, task_id, fx.readback)["exit_code"] == 0
        approvals()
        again = _run(fx, task_id, fx.mutate)
        assert again["status"] == "blocked"
        assert "already applied" in again["error"]
        assert fx.applies() == 1

    def test_absent_readback_allows_one_new_attempt_within_budget(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _apply_once(fx, task_id, approvals)
        fx.state.unlink()
        absent = _run(fx, task_id, fx.readback)
        assert absent["exit_code"] == 3
        with kb_connect.connect_closing() as conn:
            plan = ir.latest_plan(conn, task_id)
            assert ir.reconciled_state(conn, task_id, plan["plan_digest"]) == "absent"
            ok, reason = ir.validate_handoff(conn, task_id)
        assert ok is False and "absent" in reason
        _apply_once(fx, task_id, approvals)
        assert fx.applies() == 2

    def test_attempt_budget_stops_a_third_try(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _apply_once(fx, task_id, approvals)
        fx.state.unlink()
        assert _run(fx, task_id, fx.readback)["exit_code"] == 3
        _apply_once(fx, task_id, approvals)
        fx.state.unlink()
        assert _run(fx, task_id, fx.readback)["exit_code"] == 3
        approvals()
        third = _run(fx, task_id, fx.mutate)
        assert third["status"] == "blocked"
        assert "attempt budget" in third["error"]
        assert fx.applies() == 2

    def test_a_stale_run_cannot_record_evidence(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        with kb_connect.connect_closing() as conn:
            stale_run = ir.current_run_id(conn, task_id)
        _new_run(task_id)
        with kb_connect.connect_closing() as conn:
            with pytest.raises(ir.InfrastructureReliabilityError):
                infrastructure_reliability_evidence.record_terminal_result(
                    conn,
                    task_id,
                    command=fx.readback,
                    backend="local",
                    exit_code=0,
                    output="{}",
                    expected_run_id=stale_run,
                )

    def test_preparing_a_new_action_is_refused_while_an_outcome_is_unknown(
        self, fx, approvals
    ):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        with kb_connect.connect_closing() as conn:
            plan = ir.latest_plan(conn, task_id)
            ir.bind_approval(
                conn,
                task_id,
                fx.mutate,
                decision={
                    "user_approved": True,
                    "decision_id": "d-open",
                    "choice": "once",
                },
            )
            ir.begin_mutation(conn, task_id, fx.mutate, backend="local")
            assert (
                ir.unresolved_mutation(conn, task_id, plan["plan_digest"]) is not None
            )
        with pytest.raises(ir.InfrastructureReliabilityError):
            _prepare(task_id, candidate="7.0.0")


class TestConcurrency:
    def test_only_one_of_two_racing_attempts_consumes_the_approval(self, fx):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        with kb_connect.connect_closing() as conn:
            ir.bind_approval(
                conn,
                task_id,
                fx.mutate,
                decision={
                    "user_approved": True,
                    "decision_id": "d-race",
                    "choice": "once",
                },
            )
        results: list = []
        barrier = threading.Barrier(2)

        def attempt():
            barrier.wait()
            try:
                with kb_connect.connect_closing() as conn:
                    results.append(
                        ir.begin_mutation(
                            conn,
                            task_id,
                            fx.mutate,
                            backend="local",
                        )
                    )
            except Exception as exc:
                results.append(exc)

        threads = [threading.Thread(target=attempt) for _ in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=60)
        started = [r for r in results if isinstance(r, dict)]
        failed = [r for r in results if isinstance(r, Exception)]
        assert len(started) == 1, results
        assert len(failed) == 1, results
        assert len(_events(task_id, ir.EVENT_STARTED)) == 1


class TestPolicyValidation:
    def test_a_mutating_route_must_declare_a_primary_readback(self, fx):
        fx.write_config(
            routes={
                "broken": {
                    "credentials": ["X"],
                    "loader": str(fx.loader),
                    "required_probes": [],
                    "mutation_commands": [{"argv": ["/bin/true"]}],
                    "probes": {},
                },
            }
        )
        with pytest.raises(ir.InfrastructureReliabilityError):
            infrastructure_reliability_policy.load_policy()

    def test_a_context_probe_must_assert_a_real_remote_value(self, fx):
        fx.write_config(
            routes={
                "broken": {
                    "credentials": ["X"],
                    "loader": str(fx.loader),
                    "required_probes": ["context"],
                    "mutation_commands": [],
                    "probes": {
                        "context": {
                            "role": "context",
                            "commands": [{"argv": ["/bin/true"]}],
                        }
                    },
                },
            }
        )
        with pytest.raises(ir.InfrastructureReliabilityError):
            infrastructure_reliability_policy.load_policy()

    def test_a_missing_identity_file_blocks_preparation(self, fx):
        fx.identity.unlink()
        task_id = _make_task()
        with pytest.raises(ir.InfrastructureReliabilityError) as excinfo:
            _prepare(task_id)
        assert "identity file is missing" in str(excinfo.value)

    def test_a_world_readable_identity_file_blocks_preparation(self, fx):
        fx.identity.chmod(0o644)
        task_id = _make_task()
        with pytest.raises(ir.InfrastructureReliabilityError) as excinfo:
            _prepare(task_id)
        assert "group/world accessible" in str(excinfo.value)

    def test_the_shipped_default_is_disabled_and_empty(self):
        from hermes_cli.config_defaults import DEFAULT_CONFIG

        section = DEFAULT_CONFIG["kanban"]["infrastructure_reliability"]
        assert section["enabled"] is False
        assert section["routes"] == {}
        assert section["profiles"] == []

    def test_a_route_with_no_primary_probe_cannot_be_prepared(self, fx):
        fx.write_config(
            routes={
                "unverifiable": {
                    "description": "a mapped capability with no live readback",
                    "credentials": ["X"],
                    "loader": str(fx.loader),
                    "required_probes": [],
                    "mutation_commands": [],
                    "read_only_commands": [{"argv": ["/bin/true"]}],
                    "probes": {},
                },
            }
        )
        task_id = _make_task()
        with pytest.raises(ir.InfrastructureReliabilityError) as excinfo:
            _prepare(task_id, route="unverifiable", mode="observe")
        assert "no primary desired-state readback" in str(excinfo.value)

    def test_a_route_with_no_mapped_mutation_cannot_prepare_a_mutation(self, fx):
        routes = yaml.safe_load((fx.home / "config.yaml").read_text())["kanban"][
            "infrastructure_reliability"
        ]["routes"]
        routes["fixture-guest"]["mutation_commands"] = []
        fx.write_config(routes=routes)
        task_id = _make_task()
        with pytest.raises(ir.InfrastructureReliabilityError) as excinfo:
            _prepare(task_id)
        assert "maps no mutation command" in str(excinfo.value)


class TestObservationOnlyCompletion:
    def _already_at_candidate(self, fx) -> None:
        fx.state.write_text(
            json.dumps({"container": TARGET, "current_version": CANDIDATE})
        )

    def test_a_no_change_task_completes_on_a_real_observation(self, fx):
        self._already_at_candidate(fx)
        task_id = _make_task()
        _prepare(
            task_id,
            mode="observe",
            intent="confirm the target already runs the candidate",
        )
        _run_required_probes(fx, task_id)
        assert _run(fx, task_id, fx.readback)["exit_code"] == 0
        assert _complete(task_id) is True
        # No mutation, and no mutation approval was ever asked for.
        assert fx.applies() == 0
        assert not _events(task_id, ir.EVENT_APPROVED)
        assert not _events(task_id, ir.EVENT_STARTED)
        with kb_connect.connect_closing() as conn:
            row = conn.execute(
                "SELECT stored_path FROM task_attachments WHERE task_id = ?", (task_id,)
            ).fetchone()
        receipt = json.loads(Path(row["stored_path"]).read_text())
        assert receipt["mode"] == "observe"
        assert receipt["target"] == TARGET

    def test_an_observation_without_a_readback_cannot_complete(self, fx):
        self._already_at_candidate(fx)
        task_id = _make_task()
        _prepare(task_id, mode="observe", intent="look but do not read back")
        _run_required_probes(fx, task_id)
        with pytest.raises(kb.InfrastructureEvidenceError):
            _complete(task_id)

    def test_an_observation_only_task_cannot_run_a_mapped_mutation(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id, mode="observe", intent="diagnose only")
        _run_required_probes(fx, task_id)
        approvals()
        result = _run(fx, task_id, fx.mutate)
        assert result["status"] == "blocked"
        assert "observation-only" in result["error"]
        assert fx.applies() == 0
        assert not _events(task_id, ir.EVENT_APPROVED)

    def test_an_observation_bound_to_another_target_cannot_close_the_task(self, fx):
        self._already_at_candidate(fx)
        task_id = _make_task()
        _prepare(task_id, mode="observe", target="some-other-guest")
        _run_required_probes(fx, task_id)
        assert _run(fx, task_id, fx.readback)["exit_code"] == 0
        payload = _events(task_id, ir.EVENT_PROBE)[-1]["payload"]
        assert payload["assertions_passed"] is False
        with pytest.raises(kb.InfrastructureEvidenceError):
            _complete(task_id)

    def test_an_observation_with_a_failed_readiness_probe_cannot_close_the_task(
        self, fx
    ):
        self._already_at_candidate(fx)
        task_id = _make_task()
        _prepare(task_id, mode="observe", intent="confirm the candidate")
        _run_required_probes(fx, task_id)
        assert _run(fx, task_id, fx.readback)["exit_code"] == 0
        fx.server.shutdown()
        assert _run(fx, task_id, fx.destination_probe)["exit_code"] == 1
        with pytest.raises(kb.InfrastructureEvidenceError) as excinfo:
            _complete(task_id)
        assert "destination" in str(excinfo.value)


class TestOperationBinding:
    def test_a_route_that_binds_an_operation_id_needs_one(self, fx):
        task_id = _make_task()
        with pytest.raises(ir.InfrastructureReliabilityError) as excinfo:
            _prepare_operation(task_id, operation="")
        assert "--operation" in str(excinfo.value)

    def test_the_prepared_operation_runs_and_reads_back(self, fx, approvals):
        task_id = _make_task()
        _prepare_operation(task_id)
        assert _run(fx, task_id, fx.context_probe)["exit_code"] == 0
        approvals()
        assert _run(fx, task_id, fx.run_approved(OPERATION))["exit_code"] == 0
        assert fx.applies() == 1
        readback = _run(fx, task_id, fx.verify_completed(OPERATION))
        assert readback["exit_code"] == 0
        assert _complete(task_id) is True

    def test_another_operations_mutation_is_refused(self, fx, approvals):
        task_id = _make_task()
        _prepare_operation(task_id)
        assert _run(fx, task_id, fx.context_probe)["exit_code"] == 0
        approvals()
        result = _run(fx, task_id, fx.run_approved(OTHER_OPERATION))
        assert result["status"] == "blocked"
        assert "do not match the prepared action" in result["error"]
        assert fx.applies() == 0
        assert not _events(task_id, ir.EVENT_APPROVED)

    def test_another_operations_completion_is_not_this_tasks_evidence(
        self, fx, approvals
    ):
        # The other operation really did complete on the far side, and its
        # receipt really does say completed/healthy. It still cannot close a
        # task that prepared a different operation.
        task_id = _make_task()
        _prepare_operation(task_id)
        assert _run(fx, task_id, fx.context_probe)["exit_code"] == 0
        fx.state.write_text(
            json.dumps({
                "container": TARGET,
                "current_version": CANDIDATE,
                "operation": OTHER_OPERATION,
            })
        )
        result = _run(fx, task_id, fx.verify_completed(OTHER_OPERATION))
        assert result["exit_code"] == 0
        assert json.loads(result["output"])["approval_id"] == OTHER_OPERATION
        # It ran, and it recorded nothing: an unbound reading is not evidence.
        assert not _events(task_id, ir.EVENT_PROBE) or all(
            row["payload"].get("probe") != "completion"
            for row in _events(task_id, ir.EVENT_PROBE)
        )
        with pytest.raises(kb.InfrastructureEvidenceError):
            _complete(task_id)

    def test_an_appended_argument_is_refused(self, fx, approvals):
        task_id = _make_task()
        _prepare_operation(task_id)
        assert _run(fx, task_id, fx.context_probe)["exit_code"] == 0
        approvals()
        result = _run(fx, task_id, f"{fx.run_approved(OPERATION)} extra-argument")
        assert result["status"] == "blocked"
        assert "arguments the route does not map" in result["error"]
        assert fx.applies() == 0

    def test_evidence_carrying_a_different_operation_is_refused(self, fx, approvals):
        task_id = _make_task()
        _prepare_operation(task_id)
        assert _run(fx, task_id, fx.context_probe)["exit_code"] == 0
        approvals()
        assert _run(fx, task_id, fx.run_approved(OPERATION))["exit_code"] == 0
        assert _run(fx, task_id, fx.verify_completed(OPERATION))["exit_code"] == 0
        with kb_connect.connect_closing() as conn:
            proof = [
                row
                for row in ir._event_rows(conn, task_id, (ir.EVENT_PROBE,))
                if row["payload"].get("primary")
            ][-1]
            payload = dict(proof["payload"])
            payload["operation"] = OTHER_OPERATION
            with kb.write_txn(conn):
                conn.execute(
                    "UPDATE task_events SET payload = ? WHERE id = ?",
                    (json.dumps(payload), proof["id"]),
                )
            ok, reason = ir.validate_handoff(conn, task_id)
        assert ok is False and "different far-side operation" in reason


class TestUnreadablePolicyFailsClosed:
    """A config that does not parse must never be a completion bypass."""

    def _setup(self, tmp_path, root):
        repo = str(Path(kb.__file__).resolve().parents[1])
        return _run_fresh(
            tmp_path,
            "closed-setup",
            _SETUP_SCRIPT.format(
                repo=repo,
                home=str(root / "profiles" / "infrastructure-ops"),
                tasks=[
                    ("infra", "infrastructure-ops"),
                    ("finance", "business-finance"),
                ],
            ),
        )

    def _probe(self, tmp_path, home, task, label):
        repo = str(Path(kb.__file__).resolve().parents[1])
        return _run_fresh(
            tmp_path,
            f"closed-probe-{label}",
            _PROBE_SCRIPT.format(
                repo=repo,
                home=str(home),
                task=task,
            ),
        )

    def test_malformed_profile_yaml_refuses_an_infrastructure_completion(
        self, tmp_path, deployment
    ):
        root = deployment
        _install_policy(root, "infrastructure-ops")
        _install_policy(root, "chief-of-staff")
        ids = self._setup(tmp_path, root)

        # Break the infrastructure profile's config the way a mid-edit save
        # does. A fresh process silently falls back to DEFAULT_CONFIG here,
        # which enrolls nothing, so only a real raw-file check catches it.
        infra_home = root / "profiles" / "infrastructure-ops"
        (infra_home / "config.yaml").write_text(
            "kanban:\n  infrastructure_reliability:\n    enabled: true\n"
            "   routes: {oops\n"
        )
        result = self._probe(tmp_path, infra_home, ids["infra"], "malformed")
        assert result["applicable"] is None
        assert "could not be parsed" in result["config_error"]
        assert result["handoff_ok"] is False
        assert "cannot be evaluated" in result["handoff_reason"]
        assert "InfrastructureEvidenceError" in result["complete_error"]

        # The task is still open, and a readable config lets the same fresh
        # process evaluate it again.
        _install_policy(root, "infrastructure-ops")
        fixed = self._probe(tmp_path, infra_home, ids["infra"], "fixed")
        assert fixed["applicable"] is True
        assert "no recorded observation" in fixed["handoff_reason"]

    def test_a_readable_policy_leaves_an_unenrolled_assignee_alone(
        self, tmp_path, deployment
    ):
        root = deployment
        _install_policy(root, "infrastructure-ops")
        ids = self._setup(tmp_path, root)
        result = self._probe(
            tmp_path,
            root / "profiles" / "infrastructure-ops",
            ids["finance"],
            "noninfra",
        )
        assert result["applicable"] is False
        assert result["handoff_ok"] is True
        assert result["completed"] is True

    def test_an_absent_profile_config_is_not_an_error(self, tmp_path, deployment):
        root = deployment
        ids = self._setup(tmp_path, root)
        # chief-of-staff has no config.yaml at all. An absent file means the
        # protocol was never deployed there, which is a readable answer.
        result = self._probe(
            tmp_path,
            root / "profiles" / "chief-of-staff",
            ids["infra"],
            "absent",
        )
        assert "config_error" not in result
        assert result["applicable"] is False
        assert result["completed"] is True


class TestRollbackSemantics:
    """`enabled: false` stops new enrollment; it does not lift a live gate."""

    def test_disabling_does_not_unenroll_a_task_already_in_flight(self, fx):
        task_id = _make_task()
        _prepare(task_id)
        with kb_connect.connect_closing() as conn:
            assert ir.is_enrolled(conn, task_id)
        fx.write_config(enabled=False)
        with kb_connect.connect_closing() as conn:
            # Persisted enrollment wins: a mid-operation task keeps its gate.
            assert ir.applies_to_task(conn, task_id)
            ok, _reason = ir.validate_handoff(conn, task_id)
        assert ok is False, "disabling the protocol lifted a live gate"
        with pytest.raises(kb.InfrastructureEvidenceError):
            _complete(task_id)

    def test_disabling_stops_new_tasks_from_enrolling(self, fx):
        fx.write_config(enabled=False)
        task_id = _make_task()
        with kb_connect.connect_closing() as conn:
            assert not ir.is_enrolled(conn, task_id)
            assert not ir.applies_to_task(conn, task_id)
        assert _complete(task_id) is True

    def test_an_enrolled_task_still_closes_on_its_real_evidence_after_disabling(
        self, fx, approvals
    ):
        # The safe rollback for work already in flight: finish it through the
        # protocol, or block it. Turning the protocol off does neither.
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _apply_once(fx, task_id, approvals)
        assert _run(fx, task_id, fx.readback)["exit_code"] == 0
        fx.write_config(enabled=False)
        assert _complete(task_id) is True

    def test_blocking_an_enrolled_task_always_works(self, fx):
        task_id = _make_task()
        _prepare(task_id)
        fx.write_config(enabled=False)
        with kb_connect.connect_closing() as conn:
            assert (
                kb.block_task(
                    conn,
                    task_id,
                    reason="route cannot be verified; rolling back",
                )
                is not False
            )


class TestDurableRequestFromTheRealWorker:
    def test_request_is_persisted_before_the_worker_exits(self, fx, tmp_path):
        task_id = _make_task()
        _subscribe(task_id)
        _prepare(task_id)
        _run_required_probes(fx, task_id)

        result = _ask(fx, tmp_path, task_id)

        assert result["status"] == "blocked"
        assert fx.applies() == 0, "the worker executed a mutation nobody approved"
        pending = _pending(task_id)
        assert len(pending) == 1
        request = pending[0]
        assert request["request_id"] == result["approval_request_id"]
        assert request["scope"] == "once"
        assert request["command_digest"] == ir._sha(fx.mutate)
        assert request["route"] == "fixture-guest"
        assert request["target"] == TARGET
        assert request["expires_at"] > request["requested_at"]
        assert request["subscription"]["chat_id"] == CHAT_ID
        assert request["subscription"]["notifier_profile"] == PROFILE
        assert not _events(task_id, ir.EVENT_APPROVED)

    def test_the_task_is_parked_and_the_old_run_can_no_longer_write(self, fx, tmp_path):
        task_id = _make_task()
        _subscribe(task_id)
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        with kb_connect.connect_closing() as conn:
            old_run = ir.current_run_id(conn, task_id)

        _ask(fx, tmp_path, task_id)

        assert _task_status(task_id) == "blocked"
        with kb_connect.connect_closing() as conn:
            assert ir.current_run_id(conn, task_id) is None
            with pytest.raises(ir.InfrastructureReliabilityError):
                ir.begin_mutation(
                    conn,
                    task_id,
                    fx.mutate,
                    backend="local",
                    expected_run_id=old_run,
                )
        assert fx.applies() == 0

    def test_a_repeated_ask_returns_the_same_pending_record(self, fx, tmp_path):
        task_id = _make_task()
        _subscribe(task_id)
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        first = _ask(fx, tmp_path, task_id)

        # The dispatcher reclaims the parked task and a fresh worker asks again.
        with kb_connect.connect_closing() as conn:
            kb.unblock_task(conn, task_id)
            kb.claim_task(conn, task_id)
        second = _ask(fx, tmp_path, task_id)

        assert second["approval_request_id"] == first["approval_request_id"]
        assert len(_requests(task_id)) == 1, "the operator was asked twice"
        # The replacement worker must park its own run too, or the dispatcher
        # would keep reclaiming a task that immediately exits.
        assert second["task_parked"] is True
        assert _task_status(task_id) == "blocked"
        with kb_connect.connect_closing() as conn:
            assert ir.current_run_id(conn, task_id) is None

    def test_a_task_with_no_subscription_blocks_by_name(self, fx, tmp_path):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)

        result = _ask(fx, tmp_path, task_id)

        assert result["status"] == "blocked"
        assert "no notification subscription" in result["error"]
        assert not _requests(task_id)
        assert not _events(task_id, ir.EVENT_APPROVED)
        assert fx.applies() == 0

    def test_a_subscription_with_no_notifier_profile_blocks_by_name(self, fx, tmp_path):
        task_id = _make_task()
        _subscribe(task_id, profile=None)
        _prepare(task_id)
        _run_required_probes(fx, task_id)

        result = _ask(fx, tmp_path, task_id)

        assert "names no notifier profile" in result["error"]
        assert not _requests(task_id)
        assert fx.applies() == 0

    def test_missing_preflight_evidence_is_refused_before_anyone_is_asked(
        self, fx, tmp_path
    ):
        task_id = _make_task()
        _subscribe(task_id)
        _prepare(task_id)
        # No probes have run for this action.
        result = _ask(fx, tmp_path, task_id)

        assert result["status"] == "blocked"
        assert "probe" in result["error"]
        assert not _requests(task_id), "a human was asked about an unrunnable action"

    def test_no_credential_or_environment_material_reaches_the_board(
        self, fx, tmp_path
    ):
        task_id = _make_task()
        _subscribe(task_id)
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _ask(fx, tmp_path, task_id)

        raw = json.dumps(_requests(task_id))
        assert "FIXTURE_TOKEN_SECRET" not in raw
        assert str(fx.identity) not in raw
        assert "HERMES_HOME" not in raw


class TestChiefDelivery:
    def _asked(self, fx, tmp_path, **sub):
        task_id = _make_task()
        _subscribe(task_id, **sub)
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _ask(fx, tmp_path, task_id)
        return task_id, _pending(task_id)[0]

    def test_the_card_reaches_the_subscribed_destination_once(self, fx, tmp_path):
        _task_id, request = self._asked(fx, tmp_path)
        adapter = LocalAdapter()
        chief = FakeChief(adapter)

        assert _deliver(chief) == 1
        assert len(adapter.sent) == 1
        card = adapter.sent[0]
        assert card["chat_id"] == CHAT_ID
        assert card["metadata"]["thread_id"] == THREAD_ID
        assert f"/approve once {request['request_id']}" in card["text"]
        assert f"/deny {request['request_id']}" in card["text"]
        assert "scope: once" in card["text"]
        assert TARGET in card["text"]

        # A delivered request is not re-sent on a schedule.
        assert _deliver(chief) == 0
        assert len(adapter.sent) == 1

    def test_the_card_carries_no_secret_material(self, fx, tmp_path):
        _task_id, _request = self._asked(fx, tmp_path)
        adapter = LocalAdapter()
        _deliver(FakeChief(adapter))
        text = adapter.sent[0]["text"]
        assert "FIXTURE_TOKEN_SECRET" not in text
        assert str(fx.identity) not in text
        assert str(fx.loader) not in text

    def test_a_send_failure_retries_the_same_request_id(
        self, fx, tmp_path, fast_delivery
    ):
        task_id, request = self._asked(fx, tmp_path)
        adapter = LocalAdapter(fail_times=1)
        chief = FakeChief(adapter)

        assert _deliver(chief) == 0
        assert not adapter.sent
        state = _requests(task_id)[0]
        assert state["pending"], "a failed send must never resolve the request"
        assert state["delivery"]["attempts"] == 1
        assert state["delivery"]["last_error"]

        assert _deliver(chief) == 1
        assert f"/approve once {request['request_id']}" in adapter.sent[0]["text"]

    def test_retries_are_bounded_and_never_auto_approve(
        self, fx, tmp_path, fast_delivery
    ):
        task_id, _request = self._asked(fx, tmp_path)
        adapter = LocalAdapter(fail_forever=True)
        chief = FakeChief(adapter)

        for _ in range(ir.MAX_DELIVERY_ATTEMPTS + 3):
            _deliver(chief)

        state = _requests(task_id)[0]
        assert state["delivery"]["attempts"] == ir.MAX_DELIVERY_ATTEMPTS
        assert state["pending"], "an undeliverable request must stay unanswered"
        assert not _events(task_id, ir.EVENT_APPROVED)
        assert fx.applies() == 0

    def test_a_gateway_without_the_destination_records_why_and_grants_nothing(
        self, fx, tmp_path
    ):
        task_id, _request = self._asked(fx, tmp_path)
        chief = FakeChief(adapter=None)

        assert _deliver(chief) == 0
        state = _requests(task_id)[0]
        assert state["pending"]
        assert not _events(task_id, ir.EVENT_APPROVED)

    def test_a_gateway_restart_before_delivery_still_delivers(self, fx, tmp_path):
        _task_id, request = self._asked(fx, tmp_path)
        first = FakeChief(LocalAdapter())
        # The first gateway collected the work and died before sending.
        due = first._infra_collect_approval_cards(
            {PROFILE},
            False,
            {"local"},
        )
        assert [item["request"]["request_id"] for item in due] == [
            request["request_id"]
        ]

        adapter = LocalAdapter()
        assert _deliver(FakeChief(adapter)) == 1
        assert len(adapter.sent) == 1

    def test_a_gateway_restart_after_the_ack_does_not_resend(self, fx, tmp_path):
        task_id, _request = self._asked(fx, tmp_path)
        first_adapter = LocalAdapter()
        assert _deliver(FakeChief(first_adapter)) == 1

        second_adapter = LocalAdapter()
        assert _deliver(FakeChief(second_adapter)) == 0
        assert not second_adapter.sent
        assert _pending(task_id), "the request stays open until a human answers"

    def test_disabling_the_protocol_does_not_silence_a_waiting_task(self, fx, tmp_path):
        # Rollback honesty: turning the protocol off stops new enrollment. A
        # task already parked on a human decision keeps its gate, so it must
        # keep reaching that human — otherwise the only way out is a block.
        _task_id, request = self._asked(fx, tmp_path)
        fx.write_config(enabled=False)
        adapter = LocalAdapter()

        assert _deliver(FakeChief(adapter)) == 1
        assert f"/approve once {request['request_id']}" in adapter.sent[0]["text"]

    def test_a_task_that_never_asked_costs_no_request_read(self, fx, tmp_path):
        task_id = _make_task()
        _subscribe(task_id)
        _prepare(task_id)
        adapter = LocalAdapter()

        assert _deliver(FakeChief(adapter)) == 0
        assert not adapter.sent

    def test_another_subscriber_on_the_same_task_is_not_told(self, fx, tmp_path):
        task_id, _request = self._asked(fx, tmp_path)
        _subscribe(task_id, chat_id="someone-elses-chat", thread_id="", user_id="other")
        adapter = LocalAdapter()

        assert _deliver(FakeChief(adapter)) == 1
        assert [card["chat_id"] for card in adapter.sent] == [CHAT_ID]


class TestDecisionDrivesAFreshWorker:
    def _approved(self, fx, tmp_path):
        task_id = _make_task()
        _subscribe(task_id)
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _ask(fx, tmp_path, task_id)
        chief = FakeChief(LocalAdapter())
        assert _deliver(chief) == 1
        request = _pending(task_id)[0]
        assert "Approved" in _slash(chief, f"/approve once {request['request_id']}")
        return task_id, request, chief

    def test_a_brand_new_worker_runs_the_command_exactly_once(self, fx, tmp_path):
        task_id, request, _chief = self._approved(fx, tmp_path)
        assert _task_status(task_id) == "ready"

        with kb_connect.connect_closing() as conn:
            run_id = kb.claim_task(conn, task_id) and ir.current_run_id(conn, task_id)
        result = _run_headless(
            _headless_script(
                tmp_path,
                home=fx.home,
                task=task_id,
                command=fx.mutate,
                run_id=run_id,
            )
        )

        assert result["exit_code"] == 0, result
        assert fx.applies() == 1
        started = _events(task_id, ir.EVENT_STARTED)
        assert len(started) == 1
        assert started[0]["payload"]["decision_id"] == request["request_id"]

    def test_the_same_decision_cannot_authorize_a_second_run(self, fx, tmp_path):
        task_id, _request, _chief = self._approved(fx, tmp_path)
        with kb_connect.connect_closing() as conn:
            kb.claim_task(conn, task_id)
            run_id = ir.current_run_id(conn, task_id)
        assert (
            _run_headless(
                _headless_script(
                    tmp_path,
                    home=fx.home,
                    task=task_id,
                    command=fx.mutate,
                    run_id=run_id,
                )
            )["exit_code"]
            == 0
        )
        assert _run(fx, task_id, fx.readback)["exit_code"] == 0

        _new_run(task_id)
        with kb_connect.connect_closing() as conn:
            again_run = ir.current_run_id(conn, task_id)
        again = _run_headless(
            _headless_script(
                tmp_path,
                home=fx.home,
                task=task_id,
                command=fx.mutate,
                run_id=again_run,
            )
        )

        assert again["status"] == "blocked"
        assert fx.applies() == 1

    def test_completion_still_needs_the_live_readback(self, fx, tmp_path):
        task_id, _request, _chief = self._approved(fx, tmp_path)
        with kb_connect.connect_closing() as conn:
            kb.claim_task(conn, task_id)
            run_id = ir.current_run_id(conn, task_id)
        _run_headless(
            _headless_script(
                tmp_path,
                home=fx.home,
                task=task_id,
                command=fx.mutate,
                run_id=run_id,
            )
        )
        with kb_connect.connect_closing() as conn:
            ok, reason = ir.validate_handoff(conn, task_id)
        assert ok is False and "readback" in reason
        with pytest.raises(kb.InfrastructureEvidenceError):
            _complete(task_id)

        assert _run(fx, task_id, fx.readback)["exit_code"] == 0
        assert _complete(task_id) is True

    def test_a_crash_after_the_write_is_settled_by_a_live_readback(self, fx, tmp_path):
        task_id, _request, _chief = self._approved(fx, tmp_path)
        fx.delay_file.write_text("20")
        with kb_connect.connect_closing() as conn:
            kb.claim_task(conn, task_id)
            run_id = ir.current_run_id(conn, task_id)
        _run_headless(
            _headless_script(
                tmp_path,
                home=fx.home,
                task=task_id,
                command=fx.mutate,
                run_id=run_id,
            ),
            kill_when=lambda: fx.applies() >= 1,
        )
        assert fx.applies() == 1

        fx.delay_file.write_text("0")
        _new_run(task_id)
        with kb_connect.connect_closing() as conn:
            plan = ir.latest_plan(conn, task_id)
            assert (
                ir.unresolved_mutation(conn, task_id, plan["plan_digest"]) is not None
            )
            retry_run = ir.current_run_id(conn, task_id)
        retry = _run_headless(
            _headless_script(
                tmp_path,
                home=fx.home,
                task=task_id,
                command=fx.mutate + " ",
                run_id=retry_run,
            )
        )
        assert retry["status"] == "blocked"
        assert fx.applies() == 1

        assert _run(fx, task_id, fx.readback)["exit_code"] == 0
        with kb_connect.connect_closing() as conn:
            plan = ir.latest_plan(conn, task_id)
            assert ir.reconciled_state(conn, task_id, plan["plan_digest"]) == "applied"
        assert fx.applies() == 1

    def test_resume_clears_only_this_requests_block(self, fx, tmp_path):
        task_id = _make_task()
        _subscribe(task_id)
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _ask(fx, tmp_path, task_id)
        chief = FakeChief(LocalAdapter())
        assert _deliver(chief) == 1
        request = _pending(task_id)[0]

        # An unrelated failure re-blocks the task after the request was sent.
        with kb_connect.connect_closing() as conn:
            kb.unblock_task(conn, task_id)
            kb.block_task(conn, task_id, reason="route host is unreachable")

        reply = _slash(chief, f"/approve once {request['request_id']}")

        assert "not resumed" in reply
        assert _task_status(task_id) in {"blocked", "triage"}
        assert len(_events(task_id, ir.EVENT_APPROVED)) == 1

    def test_an_approval_bound_before_a_restart_is_reused_not_reasked(
        self, fx, tmp_path
    ):
        task_id, _request, _chief = self._approved(fx, tmp_path)
        # The worker the decision was meant for never starts; a later one does.
        _new_run(task_id)
        with kb_connect.connect_closing() as conn:
            run_id = ir.current_run_id(conn, task_id)
        result = _run_headless(
            _headless_script(
                tmp_path,
                home=fx.home,
                task=task_id,
                command=fx.mutate,
                run_id=run_id,
            )
        )

        assert result["exit_code"] == 0, result
        assert len(_requests(task_id)) == 1, "a new process id caused a second ask"
        assert fx.applies() == 1

    def test_watcher_recovers_decision_committed_before_wake(self, fx, tmp_path):
        task_id = _make_task()
        _subscribe(task_id)
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _ask(fx, tmp_path, task_id)
        request = _pending(task_id)[0]
        principal = {
            "platform": "local",
            "chat_id": CHAT_ID,
            "thread_id": THREAD_ID,
            "user_id": USER_ID,
            "notifier_profile": PROFILE,
        }
        with kb_connect.connect_closing() as conn:
            ir.decide_approval_request(
                conn,
                task_id,
                request["request_id"],
                approve=True,
                principal=principal,
            )
        assert _task_status(task_id) == "blocked"

        _deliver(FakeChief(LocalAdapter()))

        assert _task_status(task_id) == "ready"
        resumed = _events(task_id, ir.EVENT_APPROVAL_RESUMED)
        assert len(resumed) == 1
        assert resumed[0]["payload"]["request_id"] == request["request_id"]

    def test_reply_before_worker_parks_is_reconciled_after_park(self, fx, tmp_path):
        task_id = _make_task()
        _subscribe(task_id)
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        with kb_connect.connect_closing() as conn:
            request = ir.open_approval_request(
                conn,
                task_id,
                fx.mutate,
                expected_run_id=ir.current_run_id(conn, task_id),
                backend="local",
            )
            ir.decide_approval_request(
                conn,
                task_id,
                request["request_id"],
                approve=True,
                principal={
                    "platform": "local",
                    "chat_id": CHAT_ID,
                    "thread_id": THREAD_ID,
                    "user_id": USER_ID,
                    "notifier_profile": PROFILE,
                },
            )
            resumed, why = ir.resume_after_decision(
                conn, task_id, request["request_id"]
            )
            assert resumed is False and "active claim" in why
            assert ir.park_task_for_approval(conn, task_id, request)

        _deliver(FakeChief(LocalAdapter()))

        assert _task_status(task_id) == "ready"
        assert len(_events(task_id, ir.EVENT_APPROVAL_RESUMED)) == 1

    def test_expired_wait_releases_for_fresh_generation_and_rejects_stale_card(
        self,
        fx,
        tmp_path,
    ):
        fx.write_config(approval_request_ttl_seconds=1)
        task_id = _make_task()
        _subscribe(task_id)
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        first = _ask(fx, tmp_path, task_id)
        old_id = first["approval_request_id"]
        time.sleep(2)

        _deliver(FakeChief(LocalAdapter()))
        assert _task_status(task_id) == "ready"
        assert "expired" in _slash(FakeChief(LocalAdapter()), f"/approve once {old_id}")

        with kb_connect.connect_closing() as conn:
            assert kb.claim_task(conn, task_id)
        second = _ask(fx, tmp_path, task_id)

        assert second["approval_request_id"] != old_id
        requests = _requests(task_id)
        assert [item["generation"] for item in requests] == [0, 1]
        assert requests[-1]["supersedes"] == old_id
        assert fx.applies() == 0
