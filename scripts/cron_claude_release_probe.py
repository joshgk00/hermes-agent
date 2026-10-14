#!/usr/bin/env python3
"""Read-only Claude release precheck; wake an agent only for an update/error."""
import json
import re
import shutil
import subprocess
import urllib.request
from pathlib import Path


def probe():
    executable = shutil.which("claude")
    if not executable:
        for path in [Path.home()/".local/bin/claude", Path("/opt/homebrew/bin/claude"), Path("/usr/local/bin/claude")]:
            if path.is_file():
                executable = str(path)
                break
    if not executable:
        raise RuntimeError("claude_executable_missing")
    proc = subprocess.run([executable, "--version"], capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=20, check=False)
    version = re.search(r"\b(\d+\.\d+\.\d+)\b", proc.stdout)
    if proc.returncode or not version:
        raise RuntimeError("installed_version_unavailable")
    request = urllib.request.Request("https://api.github.com/repos/anthropics/claude-code/releases/latest", headers={"User-Agent": "Hermes-release-precheck", "Accept": "application/vnd.github+json"})
    with urllib.request.urlopen(request, timeout=20) as response:
        raw = response.read(262145)
    if len(raw) > 262144:
        raise RuntimeError("release_response_too_large")
    release = json.loads(raw)
    target = re.fullmatch(r"v?(\d+\.\d+\.\d+)", release.get("tag_name", ""))
    if not target or release.get("draft") or release.get("prerelease"):
        raise RuntimeError("stable_release_unavailable")
    installed = version.group(1)
    latest = target.group(1)
    newer = tuple(map(int, latest.split("."))) > tuple(map(int, installed.split(".")))
    return {"healthy": True, "wakeAgent": newer, "installed": installed, "latest": latest, "url": release.get("html_url")}


if __name__ == "__main__":
    try:
        result = probe()
    except Exception:  # health: allow BLE001 -- network/subprocess exceptions may contain credentials; return a fixed diagnostic
        # Never expose raw subprocess/network errors or environment values.
        result = {"healthy": False, "wakeAgent": True, "error": "claude_release_precheck_failed"}
    print(json.dumps(result, sort_keys=True, separators=(",", ":")))
