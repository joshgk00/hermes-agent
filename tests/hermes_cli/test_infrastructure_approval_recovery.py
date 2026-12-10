"""Retained infrastructure contracts, mechanically split from the original suite."""
from __future__ import annotations
import sys
from pathlib import Path
from tests import infrastructure_fixtures as fixture_module
from tests.infrastructure_fixtures import (
    CANDIDATE,
    CHAT_ID,
    FakeChief,
    LocalAdapter,
    PROFILE,
    PlatformConfig,
    TARGET,
    UNRELATED_PROFILE,
    USER_ID,
    _PROBE_SCRIPT,
    _SETUP_SCRIPT,
    _apply_once,
    _ask,
    _complete,
    _deliver,
    _events,
    _install_policy,
    _make_task,
    _new_run,
    _pending,
    _prepare,
    _requests,
    _run,
    _run_fresh,
    _run_required_probes,
    _run_worker,
    _slash,
    _subscribe,
    _task_status,
    _worker_script,
    approval_mod,
    asyncio,
    infrastructure_reliability_evidence,
    ir,
    json,
    kb,
    kb_connect,
    kb_dispatch,
    os,
    pytest,
    render_infra_approval_card,
    subprocess,
    time,
    yaml,
)

fx = fixture_module.fx
approvals = fixture_module.approvals
deployment = fixture_module.deployment
spawn_home = fixture_module.spawn_home
fast_delivery = fixture_module.fast_delivery

class TestEnrollment:
    def test_claim_enrolls_a_matching_profile(self, fx):
        task_id = _make_task()
        with kb_connect.connect_closing() as conn:
            assert ir.is_enrolled(conn, task_id)

    def test_unrelated_profile_is_untouched(self, fx):
        task_id = _make_task(assignee=UNRELATED_PROFILE)
        with kb_connect.connect_closing() as conn:
            assert not ir.is_enrolled(conn, task_id)
            assert not ir.applies_to_task(conn, task_id)
            assert ir.validate_handoff(conn, task_id) == (True, "")
            assert kb.complete_task(conn, task_id, summary="ordinary work") is True

    def test_task_created_before_the_cutoff_is_not_enrolled(self, fx):
        fx.write_config(adoption_cutoff=int(time.time()) + 3600)
        task_id = _make_task()
        with kb_connect.connect_closing() as conn:
            assert not ir.is_enrolled(conn, task_id)

    def test_unreadable_config_fails_the_claim_closed(self, fx):
        (fx.home / "config.yaml").write_text(
            "kanban:\n  infrastructure_reliability: [not, a, mapping]\n"
        )
        os.utime(fx.home / "config.yaml", (time.time() + 2, time.time() + 2))
        with kb_connect.connect_closing() as conn:
            created = kb.create_task(conn, title="broken config", assignee=PROFILE)
            task_id = getattr(created, "id", created)
            with kb.write_txn(conn):
                conn.execute(
                    "UPDATE tasks SET status='ready', claim_lock=NULL, "
                    "claim_expires=NULL, current_run_id=NULL WHERE id = ?",
                    (task_id,),
                )
            with pytest.raises(ir.InfrastructureReliabilityError):
                kb.claim_task(conn, task_id)
            row = conn.execute(
                "SELECT status, current_run_id FROM tasks WHERE id = ?", (task_id,)
            ).fetchone()
            assert row["status"] == "ready"
            assert row["current_run_id"] is None

    def test_enrollment_survives_a_config_that_stops_matching(self, fx):
        task_id = _make_task()
        fx.write_config(profiles=["some-other-profile"])
        with kb_connect.connect_closing() as conn:
            assert ir.applies_to_task(conn, task_id)

    def test_manual_complete_before_any_claim_is_still_gated(self, fx):
        task_id = _make_task(claim=False)
        with kb_connect.connect_closing() as conn:
            assert not ir.is_enrolled(conn, task_id)
            assert ir.applies_to_task(conn, task_id)
        # Nothing was observed. "Nothing to do" is a claim about the live
        # system, and an applicable task cannot close without a reading that
        # supports it — not even when no mutation was ever attempted.
        with kb_connect.connect_closing() as conn:
            with pytest.raises(kb.InfrastructureEvidenceError) as excinfo:
                kb.complete_task(conn, task_id, summary="nothing to do")
        assert "no recorded observation" in str(excinfo.value)

    def test_manual_complete_is_refused_after_a_blocked_attempt(self, fx):
        task_id = _make_task(claim=False)
        result = _run(fx, task_id, fx.mutate)
        assert result["status"] == "blocked"
        with kb_connect.connect_closing() as conn:
            with pytest.raises(kb.InfrastructureEvidenceError):
                kb.complete_task(conn, task_id, summary="done anyway")


class TestReadiness:
    def test_probes_pass_and_record_only_digests(self, fx):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        rows = _events(task_id, ir.EVENT_PROBE)
        assert {row["payload"]["probe"] for row in rows} == {
            "credential",
            "context",
            "destination",
        }
        for row in rows:
            assert row["payload"]["status"] == "passed"
            assert "output" not in row["payload"]
            assert len(row["payload"]["output_digest"]) == 64
            for value in json.dumps(row["payload"]):
                assert "FIXTURE_TOKEN_SECRET" not in row["payload"].get("loader", "")

    def test_missing_credential_name_fails_readiness_and_blocks_the_mutation(
        self, fx, approvals
    ):
        fx.loader.write_text("FIXTURE_TOKEN_ID\n")
        task_id = _make_task()
        _prepare(task_id)
        assert _run(fx, task_id, fx.credential_probe)["exit_code"] == 1
        assert _run(fx, task_id, fx.context_probe)["exit_code"] == 0
        assert _run(fx, task_id, fx.destination_probe)["exit_code"] == 0
        approvals()
        result = _run(fx, task_id, fx.mutate)
        assert result["status"] == "blocked"
        assert "credential" in result["error"]
        assert fx.applies() == 0

    def test_refused_destination_fails_readiness(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id)
        # Every required probe passes first, so the refusal below is the only
        # thing standing between this task and its mutation.
        _run_required_probes(fx, task_id)
        fx.server.shutdown()
        result = _run(fx, task_id, fx.destination_probe)
        assert result["exit_code"] == 1
        assert json.loads(result["output"])["reachable"] is False
        approvals()
        blocked = _run(fx, task_id, fx.mutate)
        assert blocked["status"] == "blocked"
        assert "destination" in blocked["error"]

    def test_wrong_target_context_fails_the_context_probe(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id, target_context="some-other-host")
        result = _run(fx, task_id, fx.context_probe)
        assert result["exit_code"] == 0
        payload = _events(task_id, ir.EVENT_PROBE)[-1]["payload"]
        assert payload["status"] == "failed"
        assert payload["assertions_passed"] is False
        approvals()
        blocked = _run(fx, task_id, fx.mutate)
        assert blocked["status"] == "blocked"
        assert fx.applies() == 0

    def test_stale_readiness_blocks_the_mutation(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        with kb_connect.connect_closing() as conn:
            with kb.write_txn(conn):
                conn.execute(
                    "UPDATE task_events SET created_at = created_at - 4000 "
                    "WHERE task_id = ? AND kind = ?",
                    (task_id, ir.EVENT_PROBE),
                )
        approvals()
        result = _run(fx, task_id, fx.mutate)
        assert result["status"] == "blocked"
        assert "stale" in result["error"]
        assert fx.applies() == 0


class TestApproval:
    def test_normal_fixed_command_mutation_obtains_and_consumes_one_approval(
        self, fx, approvals
    ):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        result = _apply_once(fx, task_id, approvals)
        assert result["exit_code"] == 0
        assert fx.applies() == 1
        approved = _events(task_id, ir.EVENT_APPROVED)
        started = _events(task_id, ir.EVENT_STARTED)
        assert len(approved) == 1 and len(started) == 1
        assert approved[0]["payload"]["decision_id"]
        assert (
            started[0]["payload"]["approval_id"]
            == approved[0]["payload"]["approval_id"]
        )

    def test_denied_approval_blocks_and_does_not_execute(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        approvals(answer="deny")
        result = _run(fx, task_id, fx.mutate)
        assert result["status"] == "blocked"
        assert fx.applies() == 0
        assert not _events(task_id, ir.EVENT_APPROVED)

    def test_unanswered_approval_blocks_and_does_not_execute(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        approvals(answer=None)
        result = _run(fx, task_id, fx.mutate)
        assert result["status"] == "blocked"
        assert fx.applies() == 0

    def test_a_cached_session_allowlist_hit_is_not_infrastructure_consent(self, fx):
        task_id = _make_task()
        _prepare(task_id)
        with kb_connect.connect_closing() as conn:
            with pytest.raises(ir.InfrastructureReliabilityError):
                ir.bind_approval(
                    conn,
                    task_id,
                    fx.mutate,
                    decision={"approved": True, "decision_id": "d-1"},
                )

    def test_redelivering_one_decision_is_idempotent(self, fx):
        task_id = _make_task()
        _prepare(task_id)
        decision = {"user_approved": True, "decision_id": "d-dup", "choice": "once"}
        with kb_connect.connect_closing() as conn:
            first = ir.bind_approval(conn, task_id, fx.mutate, decision=decision)
            second = ir.bind_approval(conn, task_id, fx.mutate, decision=decision)
        assert first["approval_id"] == second["approval_id"]
        assert len(_events(task_id, ir.EVENT_APPROVED)) == 1

    def test_a_consumed_decision_cannot_authorize_a_second_attempt(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _apply_once(fx, task_id, approvals)
        consumed_decision = _events(task_id, ir.EVENT_APPROVED)[0]["payload"][
            "decision_id"
        ]
        with kb_connect.connect_closing() as conn:
            with pytest.raises(ir.InfrastructureReliabilityError) as excinfo:
                ir.bind_approval(
                    conn,
                    task_id,
                    fx.mutate,
                    decision={
                        "user_approved": True,
                        "decision_id": consumed_decision,
                        "choice": "once",
                    },
                )
        assert "already consumed" in str(excinfo.value)
        assert fx.applies() == 1

    def test_expired_approval_is_not_usable(self, fx):
        task_id = _make_task()
        _prepare(task_id)
        with kb_connect.connect_closing() as conn:
            ir.bind_approval(
                conn,
                task_id,
                fx.mutate,
                decision={
                    "user_approved": True,
                    "decision_id": "d-exp",
                    "choice": "once",
                },
            )
            with kb.write_txn(conn):
                conn.execute(
                    "UPDATE task_events SET created_at = created_at "
                    "WHERE task_id = ? AND kind = ?",
                    (task_id, ir.EVENT_APPROVED),
                )
            rows = ir._event_rows(conn, task_id, (ir.EVENT_APPROVED,))
            payload = dict(rows[0]["payload"])
            payload["expires_at"] = int(time.time()) - 1
            with kb.write_txn(conn):
                conn.execute(
                    "UPDATE task_events SET payload = ? WHERE id = ?",
                    (json.dumps(payload), rows[0]["id"]),
                )
            assert ir.find_live_approval(conn, task_id, fx.mutate) is None

    def test_force_cannot_substitute_for_the_approval(self, fx):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        result = _run(fx, task_id, fx.mutate, force=True)
        assert result["status"] == "blocked"
        assert "force cannot substitute" in result["error"]
        assert fx.applies() == 0

    def test_background_execution_of_a_mutation_is_refused(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        approvals()
        result = _run(fx, task_id, fx.mutate, background=True)
        assert result["status"] == "blocked"
        assert "foreground" in result["error"]
        assert fx.applies() == 0

    def test_the_authority_reports_its_own_decision_identity(self, fx, approvals):
        approvals()
        decision = approval_mod.request_tool_approval("terminal", "fixture rule")
        assert decision["approved"] is True
        assert decision["user_approved"] is True
        assert decision["decision_id"]
        assert decision["choice"] == "once"

    def test_a_yolo_bypass_is_not_reported_as_a_human_decision(self, fx, monkeypatch):
        monkeypatch.setattr(
            approval_mod, "is_current_session_yolo_enabled", lambda: True
        )
        decision = approval_mod.request_tool_approval("terminal", "fixture rule")
        assert decision["approved"] is True
        assert not decision.get("user_approved")


class TestEvidenceGate:
    def _applied(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _apply_once(fx, task_id, approvals)
        assert _run(fx, task_id, fx.readback)["exit_code"] == 0
        return task_id

    def test_verified_action_completes_and_the_receipt_survives_cleanup(
        self, fx, approvals
    ):
        task_id = self._applied(fx, approvals)
        with kb_connect.connect_closing() as conn:
            row = conn.execute(
                "SELECT stored_path FROM task_attachments WHERE task_id = ?", (task_id,)
            ).fetchone()
        receipt = Path(row["stored_path"])
        assert _complete(task_id) is True
        assert receipt.is_file()
        stored = json.loads(receipt.read_text())
        assert stored["task_id"] == task_id
        assert stored["target"] == TARGET and stored["candidate"] == CANDIDATE

    def test_review_requires_the_same_evidence(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _apply_once(fx, task_id, approvals)
        with kb_connect.connect_closing() as conn:
            ok, reason = kb.request_review(
                conn,
                task_id,
                summary="please review",
                force=True,
                with_reason=True,
            )
        assert ok is False and "readback" in reason
        assert _run(fx, task_id, fx.readback)["exit_code"] == 0
        with kb_connect.connect_closing() as conn:
            ok, reason = kb.request_review(
                conn,
                task_id,
                summary="please review",
                force=True,
                with_reason=True,
            )
        assert ok is True, reason

    def test_absent_evidence_blocks_completion(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _apply_once(fx, task_id, approvals)
        with pytest.raises(kb.InfrastructureEvidenceError):
            _complete(task_id)

    def test_evidence_that_predates_the_mutation_is_refused(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        # A readback taken before the mutation reports absent, and it can
        # never stand in for a post-mutation reading.
        assert _run(fx, task_id, fx.readback)["exit_code"] == 3
        _apply_once(fx, task_id, approvals)
        with pytest.raises(kb.InfrastructureEvidenceError):
            _complete(task_id)

    def test_a_later_failed_readback_invalidates_an_earlier_pass(self, fx, approvals):
        task_id = self._applied(fx, approvals)
        fx.state.unlink()
        assert _run(fx, task_id, fx.readback)["exit_code"] == 3
        with pytest.raises(kb.InfrastructureEvidenceError):
            _complete(task_id)

    def test_stale_evidence_is_refused(self, fx, approvals):
        task_id = self._applied(fx, approvals)
        with kb_connect.connect_closing() as conn:
            with kb.write_txn(conn):
                conn.execute(
                    "UPDATE task_events SET created_at = created_at - 4000 "
                    "WHERE task_id = ? AND kind = ?",
                    (task_id, ir.EVENT_PROBE),
                )
        with pytest.raises(kb.InfrastructureEvidenceError):
            _complete(task_id)

    def test_a_tampered_receipt_is_refused(self, fx, approvals):
        task_id = self._applied(fx, approvals)
        with kb_connect.connect_closing() as conn:
            row = conn.execute(
                "SELECT stored_path FROM task_attachments WHERE task_id = ?", (task_id,)
            ).fetchone()
        path = Path(row["stored_path"])
        payload = json.loads(path.read_text())
        payload["candidate"] = "9.9.9"
        path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n")
        with pytest.raises(kb.InfrastructureEvidenceError):
            _complete(task_id)

    def test_a_deleted_receipt_is_refused(self, fx, approvals):
        task_id = self._applied(fx, approvals)
        with kb_connect.connect_closing() as conn:
            row = conn.execute(
                "SELECT stored_path FROM task_attachments WHERE task_id = ?", (task_id,)
            ).fetchone()
        Path(row["stored_path"]).unlink()
        with pytest.raises(kb.InfrastructureEvidenceError):
            _complete(task_id)

    def test_evidence_from_another_task_is_refused(self, fx, approvals):
        good = self._applied(fx, approvals)
        other = _make_task()
        _prepare(other)
        with kb_connect.connect_closing() as conn:
            proof = [
                row
                for row in ir._event_rows(conn, good, (ir.EVENT_PROBE,))
                if row["payload"].get("primary")
            ][-1]
            with kb.write_txn(conn):
                conn.execute(
                    "INSERT INTO task_events (task_id, run_id, kind, payload, created_at) "
                    "VALUES (?, ?, ?, ?, ?)",
                    (
                        other,
                        ir.current_run_id(conn, other),
                        ir.EVENT_PROBE,
                        json.dumps(proof["payload"]),
                        int(time.time()),
                    ),
                )
            ok, reason = ir.validate_handoff(conn, other)
        assert ok is False
        assert "never executed" in reason or "different task" in reason

    def test_evidence_bound_to_a_different_context_is_refused(self, fx, approvals):
        task_id = self._applied(fx, approvals)
        with kb_connect.connect_closing() as conn:
            proof = [
                row
                for row in ir._event_rows(conn, task_id, (ir.EVENT_PROBE,))
                if row["payload"].get("primary")
            ][-1]
            payload = dict(proof["payload"])
            payload["target_context"] = "some-other-host"
            with kb.write_txn(conn):
                conn.execute(
                    "UPDATE task_events SET payload = ? WHERE id = ?",
                    (json.dumps(payload), proof["id"]),
                )
            ok, reason = ir.validate_handoff(conn, task_id)
        assert ok is False and "route/target/context" in reason

    def test_a_prepared_action_that_never_ran_cannot_complete(self, fx):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        with pytest.raises(kb.InfrastructureEvidenceError):
            _complete(task_id)

    def test_the_completion_gate_is_rechecked_inside_the_write_transaction(
        self, fx, approvals, monkeypatch
    ):
        task_id = self._applied(fx, approvals)
        calls = {"n": 0}
        real = ir.validate_handoff

        def racing(conn, tid):
            calls["n"] += 1
            if calls["n"] == 1:
                return True, ""
            return real(conn, tid)

        monkeypatch.setattr(kb, "_validate_infra_handoff", racing, raising=False)
        monkeypatch.setattr(ir, "validate_handoff", racing)
        # The pre-check passes; a concurrent failed readback lands before the
        # transaction re-check, which must still refuse.
        fx.state.unlink()
        assert _run(fx, task_id, fx.readback)["exit_code"] == 3
        with pytest.raises(kb.InfrastructureEvidenceError):
            _complete(task_id)
        assert calls["n"] >= 2


class TestRouteMaterialChecks:
    def test_a_loader_missing_a_declared_credential_name_fails_readiness(
        self, fx, approvals
    ):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        fx.loader.write_text("FIXTURE_TOKEN_ID\n")
        result = _run(fx, task_id, fx.credential_probe)
        assert result["exit_code"] == 1
        assert json.loads(result["output"])["missing"] == ["FIXTURE_TOKEN_SECRET"]
        approvals()
        blocked = _run(fx, task_id, fx.mutate)
        assert blocked["status"] == "blocked"
        assert "credential" in blocked["error"]
        assert fx.applies() == 0

    def test_probe_evidence_records_credential_names_and_never_values(self, fx):
        task_id = _make_task()
        _prepare(task_id)
        _run(fx, task_id, fx.credential_probe)
        payload = _events(task_id, ir.EVENT_PROBE)[-1]["payload"]
        assert payload["credentials"] == ["FIXTURE_TOKEN_ID", "FIXTURE_TOKEN_SECRET"]
        assert payload["loader"] == str(fx.loader)
        assert "output" not in payload
        assert len(payload["output_digest"]) == 64


class TestApprovalDeliveryAcrossInterruption:
    def test_a_fresh_worker_gets_its_own_decision_over_the_same_transport(
        self, fx, tmp_path, approvals
    ):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        fx.delay_file.write_text("20")

        _run_worker(
            _worker_script(
                tmp_path,
                home=fx.home,
                task=task_id,
                command=fx.mutate,
                want_approval=True,
            ),
            kill_when=lambda: fx.applies() >= 1,
        )
        first = _events(task_id, ir.EVENT_APPROVED)
        assert len(first) == 1, "the killed worker never obtained a real decision"
        consumed_decision = first[0]["payload"]["decision_id"]

        # The live readback settles the interrupted attempt as absent.
        fx.delay_file.write_text("0")
        fx.state.unlink()
        _new_run(task_id)
        assert _run(fx, task_id, fx.readback)["exit_code"] == 3

        # A genuinely fresh process obtains its own second decision over the
        # same persisted transport. The consumed one is never reminted.
        retry = _run_worker(
            _worker_script(
                tmp_path,
                home=fx.home,
                task=task_id,
                command=fx.mutate,
                want_approval=True,
            )
        )
        assert retry["exit_code"] == 0, retry
        approved = _events(task_id, ir.EVENT_APPROVED)
        assert len(approved) == 2
        assert approved[1]["payload"]["decision_id"] != consumed_decision
        assert (
            approved[1]["payload"]["approval_id"] != first[0]["payload"]["approval_id"]
        )
        assert fx.applies() == 2

    def test_a_fresh_worker_without_an_answered_approval_cannot_mutate(
        self, fx, tmp_path
    ):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        result = _run_worker(
            _worker_script(
                tmp_path,
                home=fx.home,
                task=task_id,
                command=fx.mutate,
                want_approval=False,
            )
        )
        assert result["status"] == "blocked"
        assert fx.applies() == 0
        assert not _events(task_id, ir.EVENT_APPROVED)


class TestProfileDeploymentShape:
    """Fresh processes under each real-shaped HERMES_HOME."""

    TASKS = [
        ("infra_from_infra", "infrastructure-ops"),
        ("infra_from_chief", "infrastructure-ops"),
        ("infra_from_finance", "infrastructure-ops"),
        ("infra_from_root", "infrastructure-ops"),
        ("chief_own", "chief-of-staff"),
        ("finance_own", "business-finance"),
    ]

    def _board(self, tmp_path: Path, root: Path) -> dict:
        repo = str(Path(kb.__file__).resolve().parents[1])
        return _run_fresh(
            tmp_path,
            "deploy-setup",
            _SETUP_SCRIPT.format(
                repo=repo,
                home=str(root / "profiles" / "infrastructure-ops"),
                tasks=self.TASKS,
            ),
        )

    def _probe(
        self, tmp_path: Path, root: Path, profile_home: Path, task: str, label: str
    ) -> dict:
        repo = str(Path(kb.__file__).resolve().parents[1])
        return _run_fresh(
            tmp_path,
            f"deploy-probe-{label}",
            _PROBE_SCRIPT.format(
                repo=repo,
                home=str(profile_home),
                task=task,
            ),
        )

    def test_policy_in_both_profiles_gates_only_infrastructure_assignees(
        self, tmp_path, deployment
    ):
        root = deployment
        _install_policy(root, "infrastructure-ops")
        _install_policy(root, "chief-of-staff")
        ids = self._board(tmp_path, root)

        chief_home = root / "profiles" / "chief-of-staff"
        infra_home = root / "profiles" / "infrastructure-ops"

        # A chief-of-staff worker completing an INFRASTRUCTURE-assigned task
        # is gated, because the identical policy is installed in the chief
        # profile's own config.yaml.
        gated = self._probe(
            tmp_path,
            root,
            chief_home,
            ids["infra_from_chief"],
            "chief-infra",
        )
        assert gated["config_path"] == str(chief_home / "config.yaml")
        assert gated["applicable"] is True
        assert gated["handoff_ok"] is False
        assert "no recorded observation" in gated["handoff_reason"]
        assert "InfrastructureEvidenceError" in gated["complete_error"]

        # The same task from the infrastructure profile is gated identically.
        infra = self._probe(
            tmp_path,
            root,
            infra_home,
            ids["infra_from_infra"],
            "infra-infra",
        )
        assert infra["applicable"] is True
        assert infra["handoff_ok"] is False

        # A chief-of-staff worker's OWN chief-assigned task is untouched:
        # `profiles` filters on the assignee, not on where the worker runs.
        own = self._probe(tmp_path, root, chief_home, ids["chief_own"], "chief-own")
        assert own["applicable"] is False
        assert own["handoff_ok"] is True
        assert own["completed"] is True

    def test_a_profile_without_the_policy_is_unchanged(self, tmp_path, deployment):
        root = deployment
        _install_policy(root, "infrastructure-ops")
        _install_policy(root, "chief-of-staff")
        ids = self._board(tmp_path, root)

        # business-finance never received the fragment, so nothing there is
        # gated — not even an infrastructure-assigned task.
        finance_home = root / "profiles" / "business-finance"
        result = self._probe(
            tmp_path,
            root,
            finance_home,
            ids["infra_from_finance"],
            "finance-infra",
        )
        assert result["applicable"] is False
        assert result["completed"] is True

        own = self._probe(
            tmp_path,
            root,
            finance_home,
            ids["finance_own"],
            "finance-own",
        )
        assert own["applicable"] is False
        assert own["completed"] is True

    def test_the_root_config_is_not_inherited_by_a_profile(self, tmp_path, deployment):
        root = deployment
        # The policy is installed ONLY at <root>/config.yaml, which the
        # deployment fixture already wrote. No profile config carries it.
        ids = self._board(tmp_path, root)
        result = self._probe(
            tmp_path,
            root,
            root / "profiles" / "infrastructure-ops",
            ids["infra_from_root"],
            "root-inherit",
        )
        assert result["applicable"] is False, (
            "a profile inherited the root config; the deployment guide would be wrong"
        )
        assert result["completed"] is True

        # Running with HERMES_HOME at the root itself does read it, which is
        # why the fragment has to be installed per profile.
        at_root = self._probe(
            tmp_path,
            root,
            root,
            ids["infra_from_chief"],
            "at-root",
        )
        assert at_root["applicable"] is True


class TestHeadlessIdentityIsTheProductionOne:
    """The worker script above must match what the dispatcher actually spawns.

    Driven by calling the real ``_default_spawn`` with the process launcher
    replaced by a recorder, so the argv and environment under test are the ones
    production builds — not a description of them.
    """

    def test_the_dispatcher_launches_a_quiet_worker_with_no_stdin(
        self, spawn_home, tmp_path, monkeypatch
    ):
        task_id = _make_task()
        recorded: dict = {}

        class _Recorder:
            def __init__(self, cmd, **kwargs):
                recorded["cmd"] = list(cmd)
                recorded["kwargs"] = dict(kwargs)
                self.pid = 4242

        monkeypatch.setattr(subprocess, "Popen", _Recorder)
        with kb_connect.connect_closing() as conn:
            task = kb.get_task(conn, task_id)
        pid = kb_dispatch._default_spawn(task, str(tmp_path))

        assert pid == 4242
        assert recorded["kwargs"]["stdin"] is subprocess.DEVNULL
        cmd = recorded["cmd"]
        # The worker is not a `hermes chat` subprocess: it is the detached
        # kanban worker client (owner-profile client), portable across profiles.
        assert "hermes_cli.kanban_worker_client" in cmd
        assert "-m" in cmd
        env = recorded["kwargs"]["env"]
        assert env["HERMES_SESSION_SOURCE"] == "kanban"
        assert env["HERMES_KANBAN_TASK"] == task_id
        assert env["HERMES_KANBAN_RUN_ID"]
        assert env["HERMES_KANBAN_CLAIM_LOCK"]

    def test_enrolled_worker_gets_clean_runtime_and_exact_dispatch_context(
        self, spawn_home, tmp_path, monkeypatch
    ):
        task_id = _make_task()
        recorded: dict = {}

        class _Recorder:
            def __init__(self, cmd, **kwargs):
                recorded["kwargs"] = dict(kwargs)
                self.pid = 4243

        monkeypatch.setattr(subprocess, "Popen", _Recorder)
        monkeypatch.setenv("HOME", "/synthetic/real-home")
        monkeypatch.setenv("PATH", "/synthetic/runtime/bin")
        monkeypatch.setenv("VIRTUAL_ENV", "/synthetic/runtime/venv")
        monkeypatch.setenv("CHIEF_EXTERNAL_SOURCE_CANARY", "synthetic-parent-only")
        monkeypatch.setenv("PROXMOX_SSH_PASSWORD", "synthetic-parent-root-ssh")
        monkeypatch.setenv("CLOUDFLARE_API_TOKEN", "synthetic-parent-cloudflare")
        monkeypatch.setenv("MATTERMOST_TOKEN", "synthetic-parent-messaging")
        with kb_connect.connect_closing() as conn:
            task = kb.get_task(conn, task_id)
        # The access boundary follows the durable claim-time event, not a
        # later config edit that stops new enrollment.
        (spawn_home / "config.yaml").write_text(
            yaml.safe_dump(
                {
                    "kanban": {
                        "infrastructure_reliability": {
                            "enabled": False,
                            "profiles": [UNRELATED_PROFILE],
                            "routes": {},
                        }
                    }
                },
                sort_keys=True,
            )
        )

        assert kb_dispatch._default_spawn(task, str(tmp_path)) == 4243

        env = recorded["kwargs"]["env"]
        assert env["HOME"] == "/synthetic/real-home"
        assert "/synthetic/runtime/bin" in env["PATH"].split(os.pathsep)
        assert "VIRTUAL_ENV" not in env
        assert env["HERMES_HOME"] == str(spawn_home / "profiles" / PROFILE)
        assert env["HERMES_PROFILE"] == PROFILE
        assert env["HERMES_KANBAN_TASK"] == task_id
        assert env["HERMES_KANBAN_RUN_ID"] == str(task.current_run_id)
        assert env["HERMES_KANBAN_CLAIM_LOCK"] == task.claim_lock
        assert env["HERMES_KANBAN_WORKSPACE"] == str(tmp_path)
        assert env["HERMES_KANBAN_BOARD"] == kb.get_current_board()
        assert env["HERMES_KANBAN_DB"] == str(kb.kanban_db_path())
        assert env["HERMES_KANBAN_WORKSPACES_ROOT"] == str(kb.workspaces_root())
        assert env["TERMINAL_CWD"] == str(tmp_path)
        for parent_only in (
            "CHIEF_EXTERNAL_SOURCE_CANARY",
            "PROXMOX_SSH_PASSWORD",
            "CLOUDFLARE_API_TOKEN",
            "MATTERMOST_TOKEN",
        ):
            assert parent_only not in env

    def test_non_enrolled_worker_keeps_historical_shell_inheritance(
        self, spawn_home, tmp_path, monkeypatch
    ):
        task_id = _make_task(assignee=UNRELATED_PROFILE)
        recorded: dict = {}

        class _Recorder:
            def __init__(self, cmd, **kwargs):
                recorded["env"] = dict(kwargs["env"])
                self.pid = 4244

        monkeypatch.setattr(subprocess, "Popen", _Recorder)
        monkeypatch.setenv("UNREGISTERED_PARENT_CANARY", "synthetic-preserved")
        with kb_connect.connect_closing() as conn:
            task = kb.get_task(conn, task_id)

        assert kb_dispatch._default_spawn(task, str(tmp_path)) == 4244
        assert recorded["env"]["UNREGISTERED_PARENT_CANARY"] == "synthetic-preserved"

    def test_fresh_enrolled_child_loads_only_its_profile_secret_and_model(
        self, spawn_home, tmp_path, monkeypatch
    ):
        """Exercise spawn env -> fresh child loader/config without a network call."""
        task_id = _make_task()
        profile_home = spawn_home / "profiles" / PROFILE
        helper = profile_home / "synthetic-secret-helper.sh"
        helper.write_text(
            "#!/bin/sh\nprintf 'INFRA_OWN_CANARY=synthetic-profile-only\\n'\n"
        )
        helper.chmod(0o700)
        (profile_home / "config.yaml").write_text(
            yaml.safe_dump(
                {
                    "model": {
                        "default": "gpt-5.6-sol",
                        "provider": "openai-codex",
                        "base_url": "https://chatgpt.com/backend-api/codex",
                    },
                    "terminal": {"backend": "local"},
                    "secrets": {
                        "command": {"enabled": True, "command": str(helper)}
                    },
                },
                sort_keys=True,
            )
        )
        recorded: dict = {}

        class _Recorder:
            def __init__(self, cmd, **kwargs):
                recorded["env"] = dict(kwargs["env"])
                self.pid = 4245

        real_popen = subprocess.Popen
        monkeypatch.setattr(subprocess, "Popen", _Recorder)
        monkeypatch.setenv("CHIEF_ARBITRARY_ROOT_SECRET", "synthetic-parent-only")
        with kb_connect.connect_closing() as conn:
            task = kb.get_task(conn, task_id)
        kb_dispatch._default_spawn(task, str(tmp_path))
        monkeypatch.setattr(subprocess, "Popen", real_popen)

        child_code = """
import json, os
from hermes_cli.env_loader import load_hermes_dotenv
load_hermes_dotenv(hermes_home=os.environ["HERMES_HOME"])
from hermes_cli.runtime_provider import _get_model_config
model = _get_model_config()
print(json.dumps({
    "own_secret_loaded": bool(os.environ.get("INFRA_OWN_CANARY")),
    "parent_secret_present": "CHIEF_ARBITRARY_ROOT_SECRET" in os.environ,
    "home": os.environ.get("HERMES_HOME"),
    "profile": os.environ.get("HERMES_PROFILE"),
    "model": model.get("default"),
    "provider": model.get("provider"),
    "base_url": model.get("base_url"),
    "terminal_backend": os.environ.get("TERMINAL_ENV"),
}, sort_keys=True))
"""
        child = subprocess.run(
            [sys.executable, "-c", child_code],
            check=False,
            cwd=str(Path(kb.__file__).resolve().parents[1]),
            env=recorded["env"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert child.returncode == 0, child.stderr
        result = json.loads(child.stdout.strip().splitlines()[-1])
        assert result == {
            "base_url": "https://chatgpt.com/backend-api/codex",
            "home": str(profile_home),
            "model": "gpt-5.6-sol",
            "own_secret_loaded": True,
            "parent_secret_present": False,
            "profile": PROFILE,
            "provider": "openai-codex",
            "terminal_backend": "local",
        }

    def test_a_worker_with_no_tty_takes_the_one_shot_branch(self, monkeypatch):
        # The one-shot branch is where cli.py marks the session as single-query.
        # A worker's stdin is /dev/null, so it can never seed an interactive
        # session and can never have a person waiting at a prompt.
        from cli import _should_seed_interactive

        class _NoTty:
            def isatty(self):
                return False

        monkeypatch.setattr(sys, "stdin", _NoTty())
        monkeypatch.setattr(sys, "stdout", _NoTty())
        assert (
            _should_seed_interactive("work kanban task t_1", None, False, False)
            is False
        )

    def test_that_session_cannot_reach_a_human_inline(self, spawn_home, tmp_path):
        probe = tmp_path / "probe.py"
        probe.write_text(
            "import os, sys\n"
            f"sys.path.insert(0, {str(Path(kb.__file__).resolve().parents[1])!r})\n"
            f"os.environ['HERMES_HOME'] = {str(spawn_home)!r}\n"
            "os.environ['HERMES_SESSION_SOURCE'] = 'kanban'\n"
            "os.environ['HERMES_SINGLE_QUERY_SESSION'] = '1'\n"
            "from approval.gate import can_resolve_human_approval_inline\n"
            "print('INLINE', can_resolve_human_approval_inline())\n"
        )
        out = subprocess.run(
            [sys.executable, str(probe)],
            check=False,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert "INLINE False" in out.stdout, out


class TestAuthenticatedDecision:
    def _delivered(self, fx, tmp_path):
        task_id = _make_task()
        _subscribe(task_id)
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _ask(fx, tmp_path, task_id)
        adapter = LocalAdapter()
        chief = FakeChief(adapter)
        assert _deliver(chief) == 1
        return task_id, _pending(task_id)[0], chief

    def test_the_subscriber_can_approve_once_and_the_task_becomes_ready(
        self, fx, tmp_path
    ):
        task_id, request, chief = self._delivered(fx, tmp_path)
        rid = request["request_id"]

        reply = _slash(chief, f"/approve once {rid}")

        assert "Approved" in reply and rid in reply
        assert _task_status(task_id) == "ready"
        decided = _events(task_id, ir.EVENT_APPROVAL_DECIDED)
        assert len(decided) == 1
        assert decided[0]["payload"]["approved"] is True
        assert decided[0]["payload"]["choice"] == "once"
        assert decided[0]["payload"]["principal"]["user_id"] == USER_ID
        bound = _events(task_id, ir.EVENT_APPROVED)
        assert len(bound) == 1
        assert bound[0]["payload"]["decision_id"] == rid
        assert bound[0]["payload"]["command_digest"] == ir._sha(fx.mutate)
        assert bound[0]["payload"]["scope"] == "one_action"

    def test_a_decision_from_another_user_is_refused(self, fx, tmp_path):
        task_id, request, chief = self._delivered(fx, tmp_path)
        reply = _slash(
            chief,
            f"/approve once {request['request_id']}",
            user_id="somebody-else",
        )
        assert "different user" in reply
        assert _pending(task_id)
        assert not _events(task_id, ir.EVENT_APPROVED)
        assert _task_status(task_id) == "blocked"

    def test_a_decision_from_another_thread_is_refused(self, fx, tmp_path):
        task_id, request, chief = self._delivered(fx, tmp_path)
        reply = _slash(
            chief,
            f"/approve once {request['request_id']}",
            thread_id="thread-99",
        )
        assert "different thread" in reply
        assert _pending(task_id)
        assert not _events(task_id, ir.EVENT_APPROVED)

    def test_a_decision_from_another_chat_is_refused(self, fx, tmp_path):
        task_id, request, chief = self._delivered(fx, tmp_path)
        reply = _slash(
            chief,
            f"/approve once {request['request_id']}",
            chat_id="another-chat",
        )
        assert "different chat" in reply
        assert not _events(task_id, ir.EVENT_APPROVED)

    def test_a_decision_routed_through_another_profile_is_refused(self, fx, tmp_path):
        task_id, request, chief = self._delivered(fx, tmp_path)
        reply = _slash(
            chief,
            f"/approve once {request['request_id']}",
            profile=UNRELATED_PROFILE,
        )
        assert "notifier profile" in reply
        assert not _events(task_id, ir.EVENT_APPROVED)

    def test_a_changed_plan_invalidates_the_request_visibly(self, fx, tmp_path):
        task_id, request, chief = self._delivered(fx, tmp_path)
        _prepare(task_id, candidate="9.9.9")

        reply = _slash(chief, f"/approve once {request['request_id']}")

        assert "changed" in reply
        assert not _events(task_id, ir.EVENT_APPROVED)
        assert _task_status(task_id) == "blocked"

    def test_an_expired_request_cannot_be_answered(self, fx, tmp_path):
        fx.write_config(approval_request_ttl_seconds=1)
        task_id = _make_task()
        _subscribe(task_id)
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _ask(fx, tmp_path, task_id)
        request = _requests(task_id)[0]
        chief = FakeChief(LocalAdapter())
        time.sleep(2)

        reply = _slash(chief, f"/approve once {request['request_id']}")

        assert "expired" in reply
        assert not _events(task_id, ir.EVENT_APPROVED)

    def test_session_and_always_cannot_widen_an_infrastructure_decision(
        self, fx, tmp_path
    ):
        task_id, request, chief = self._delivered(fx, tmp_path)
        for widening in ("always", "session", "all"):
            reply = _slash(chief, f"/approve {widening} {request['request_id']}")
            assert "single action" in reply
        assert not _events(task_id, ir.EVENT_APPROVED)

    def test_an_unknown_request_id_resolves_to_nothing(self, fx, tmp_path):
        task_id, _request, chief = self._delivered(fx, tmp_path)
        reply = _slash(chief, "/approve once " + ("0" * 64))
        assert "No open infrastructure approval request" in reply
        assert _pending(task_id)

    def test_a_replayed_decision_is_idempotent(self, fx, tmp_path):
        task_id, request, chief = self._delivered(fx, tmp_path)
        rid = request["request_id"]
        first = _slash(chief, f"/approve once {rid}")
        second = _slash(chief, f"/approve once {rid}")

        assert "Approved" in first and "Approved" in second
        assert len(_events(task_id, ir.EVENT_APPROVAL_DECIDED)) == 1
        assert len(_events(task_id, ir.EVENT_APPROVED)) == 1

    def test_a_duplicate_from_the_wrong_owner_is_still_refused(self, fx, tmp_path):
        task_id, request, chief = self._delivered(fx, tmp_path)
        rid = request["request_id"]
        assert "Approved" in _slash(chief, f"/approve once {rid}")

        replay = _slash(chief, f"/approve once {rid}", user_id="somebody-else")

        assert "different user" in replay
        assert len(_events(task_id, ir.EVENT_APPROVAL_DECIDED)) == 1
        assert len(_events(task_id, ir.EVENT_APPROVED)) == 1

    def test_empty_subscription_identity_cannot_create_human_authority(
        self,
        fx,
        tmp_path,
    ):
        task_id = _make_task()
        _subscribe(task_id, user_id="")
        _prepare(task_id)
        _run_required_probes(fx, task_id)

        result = _ask(fx, tmp_path, task_id)

        assert "no subscriber identity" in result["error"]
        assert not _requests(task_id)
        assert not _events(task_id, ir.EVENT_APPROVED)

    def test_mattermost_event_normalization_reaches_existing_authenticated_handler(
        self, fx, tmp_path
    ):
        from plugins.platforms.mattermost.adapter import MattermostAdapter

        task_id = _make_task()
        _subscribe(task_id, platform="mattermost", thread_id="")
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        request = _ask(fx, tmp_path, task_id)
        rid = request["approval_request_id"]

        adapter = MattermostAdapter(
            PlatformConfig(
                enabled=True,
                token="fixture-token",
                extra={"url": "https://mattermost.invalid"},
            )
        )
        adapter._bot_user_id = "hermes-bot-id"
        adapter._bot_username = "hermes-bot"
        chief = FakeChief()
        replies = []

        async def authenticated_handler(event):
            replies.append(await chief._handle_approve_command(event))

        adapter.handle_message = authenticated_handler
        event = {
            "event": "posted",
            "data": {
                "channel_type": "P",
                "sender_name": "@operator",
                "post": json.dumps(
                    {
                        "id": "mattermost-reply",
                        "user_id": USER_ID,
                        "channel_id": CHAT_ID,
                        "message": f"@hermes-bot /approve once {rid}",
                    }
                ),
            },
        }

        asyncio.run(adapter._handle_ws_event(event))

        assert len(replies) == 1 and "Approved" in replies[0]
        assert _task_status(task_id) == "ready"
        assert len(_events(task_id, ir.EVENT_APPROVED)) == 1

    def test_a_rejected_decision_consumes_no_other_request(self, fx, tmp_path):
        mine, my_request, chief = self._delivered(fx, tmp_path)
        theirs, their_request, _ = self._delivered(fx, tmp_path)

        refused = _slash(
            chief,
            f"/approve once {their_request['request_id']}",
            user_id="somebody-else",
        )
        assert "different user" in refused
        assert _pending(theirs)
        assert _pending(mine)
        assert "Approved" in _slash(chief, f"/approve once {my_request['request_id']}")
        assert _pending(theirs), "answering one request must not settle another"

    def test_denial_leaves_the_task_blocked_with_the_reason(self, fx, tmp_path):
        task_id, request, chief = self._delivered(fx, tmp_path)

        reply = _slash(
            chief,
            f"/deny {request['request_id']} not during the freeze",
        )

        assert "Denied" in reply
        assert _task_status(task_id) == "blocked"
        assert not _events(task_id, ir.EVENT_APPROVED)
        decided = _events(task_id, ir.EVENT_APPROVAL_DECIDED)[0]["payload"]
        assert decided["approved"] is False
        assert "freeze" in decided["reason"]
        with kb_connect.connect_closing() as conn:
            assert "was denied" in infrastructure_reliability_evidence.worker_context(conn, task_id)

    def test_the_ordinary_interactive_approval_path_is_unchanged(self, fx, approvals):
        # No request id in the message, so /approve resolves the in-memory
        # queue exactly as it always has.
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _apply_once(fx, task_id, approvals)
        assert fx.applies() == 1
        assert not _requests(task_id)


class TestApprovalCardRendering:
    def test_the_card_names_the_exact_replies(self, fx, tmp_path):
        task_id = _make_task()
        _subscribe(task_id)
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _ask(fx, tmp_path, task_id)
        request = _pending(task_id)[0]

        with kb_connect.connect_closing() as conn:
            task = kb.get_task(conn, task_id)
        card = render_infra_approval_card(request, board="operations", task=task)

        assert "[operations]" in card
        assert f"/approve once {request['request_id']}" in card
        assert f"/deny {request['request_id']}" in card
        assert "attempt 1 of 2" in card
