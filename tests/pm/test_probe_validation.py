"""Passive PM checks validate dependencies in their own process before dispatch."""
import json
from functools import partial
from pathlib import Path
import subprocess
import sys

import pytest


def probe_site(tmp_path, broken=None):
    site = tmp_path / "site"
    audit = tmp_path / "imports.jsonl"
    modules = ["packaging", "tomli_w", "truststore", "ruamel.yaml"]
    for module in modules:
        package = site.joinpath(*module.split("."))
        package.mkdir(parents=True)
        body = (
            "import os,json\nfrom pathlib import Path\n"
            f"with Path({str(audit)!r}).open('a') as stream:\n"
            f" stream.write(json.dumps({{'module':{module!r},'pid':os.getpid()}})+'\\n')\n"
        )
        body += "raise ImportError('damaged dependency')\n" if module == broken else "YAML = object\n"
        (package / "__init__.py").write_text(body)
    (site / "ruamel" / "__init__.py").write_text("")
    return site, audit


def test_probe_validates_once_in_the_dispatched_process(tmp_path, monkeypatch):
    from pm import runtime

    site, audit = probe_site(tmp_path)
    monkeypatch.setattr(runtime, "_resident_runtime", lambda: (Path(sys.executable), site))
    script = tmp_path / "worker with spaces.py"
    script.write_text(
        "import os,json,sys\nimport packaging,tomli_w,truststore\nfrom ruamel.yaml import YAML\n"
        "print(json.dumps({'pid':os.getpid(),'args':sys.argv[1:],'path':sys.path}))\n"
    )
    command = runtime.runtime_command(script, ["one argument"], bootstrap=False, probe=True)
    result = subprocess.run(command, capture_output=True, text=True, timeout=10, check=False)
    assert result.returncode == 0, result.stderr
    report = json.loads(result.stdout)
    imports = [json.loads(line) for line in audit.read_text().splitlines()]
    assert [row["module"] for row in imports] == ["packaging", "tomli_w", "truststore", "ruamel.yaml"]
    assert {row["pid"] for row in imports} == {report["pid"]}
    assert report["args"] == ["one argument"]
    assert str(site) in report["path"]
    assert not any(Path(value).name in {"site-packages", "dist-packages"} for value in report["path"])


@pytest.mark.parametrize("broken", ["packaging", "tomli_w", "truststore", "ruamel.yaml"])
def test_broken_probe_refuses_before_worker_dispatch(tmp_path, monkeypatch, broken):
    from pm import client, runtime

    site, audit = probe_site(tmp_path, broken)
    monkeypatch.setattr(runtime, "_resident_runtime", lambda: (Path(sys.executable), site))
    monkeypatch.setattr(client, "is_runtime", lambda: False)
    monkeypatch.setattr("pm.runtime_stage.stage_runtime", lambda *a, **kw: pytest.fail("passive probe repaired PM"))
    assert client.venv_is_current() is False
    imports = [json.loads(line)["module"] for line in audit.read_text().splitlines()]
    assert imports[-1] == broken


def test_missing_probe_interpreter_is_not_current(tmp_path, monkeypatch):
    from pm import client, runtime

    monkeypatch.setattr(runtime, "_resident_runtime", lambda: (tmp_path / "missing-python", tmp_path))
    monkeypatch.setattr(client, "is_runtime", lambda: False)
    assert client.venv_is_current() is False


def test_broken_probe_with_large_request_still_returns_false(tmp_path, monkeypatch):
    from pm import client, runtime

    site, _ = probe_site(tmp_path, "packaging")
    monkeypatch.setattr(runtime, "_resident_runtime", lambda: (Path(sys.executable), site))
    monkeypatch.setattr(client, "is_runtime", lambda: False)
    assert client.venv_is_current(extras=["x" * (2 * 1024 * 1024)]) is False


def test_hung_dependency_validation_is_bounded_before_dispatch(tmp_path, monkeypatch):
    from pm import client, runtime

    site, _ = probe_site(tmp_path)
    (site / "packaging" / "__init__.py").write_text("from threading import Event\nEvent().wait()\n")
    monkeypatch.setattr(runtime, "_resident_runtime", lambda: (Path(sys.executable), site))
    monkeypatch.setattr(runtime, "_probe_launch", partial(runtime._probe_launch, timeout=0.1))
    monkeypatch.setattr(client, "is_runtime", lambda: False)
    assert client.venv_is_current() is False


def test_deferred_probe_never_bootstraps(tmp_path):
    from pm import runtime

    with pytest.raises(ValueError):
        runtime.runtime_command(tmp_path / "worker.py", probe=True)
    with pytest.raises(ValueError):
        runtime.runtime_python(_defer_validation=True)
    with pytest.raises(ValueError):
        runtime.prepare_runtime(tmp_path / "uv", tmp_path / "python", tmp_path,
                                _defer_validation=True)
