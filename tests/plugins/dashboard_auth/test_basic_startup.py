"""Loading dashboard auth must not spend KDF work before a login is requested."""
import subprocess
import sys
from pathlib import Path
from unittest.mock import Mock

import pytest

from plugins.dashboard_auth import basic
from hermes_cli.dashboard_auth import InvalidCredentialsError


def test_import_does_not_hash_a_password():
    source = Path(__file__).resolve().parents[3]
    code = f"""
import hashlib, sys
sys.path.insert(0, {str(source)!r})
def forbidden(*args, **kwargs):
    raise AssertionError('module import performed password hashing')
hashlib.scrypt = forbidden
import plugins.dashboard_auth.basic
"""
    result = subprocess.run([sys.executable, "-I", "-c", code], capture_output=True,
                            text=True, timeout=10, check=False)
    assert result.returncode == 0, result.stderr


def test_unknown_username_keeps_the_same_kdf_work_and_never_authenticates(monkeypatch):
    password_hash = basic.hash_password("known-test-password")
    provider = basic.BasicAuthProvider(username="known", password_hash=password_hash,
                                       secret=b"test-signing-key-with-enough-bytes")
    scrypt = Mock(wraps=basic.hashlib.scrypt)
    monkeypatch.setattr(basic.hashlib, "scrypt", scrypt)
    work = []
    for username, password in [("known", "incorrect"), ("unknown", "incorrect"),
                               ("unknown", "dummy-password-for-constant-time-verify")]:
        scrypt.reset_mock()
        with pytest.raises(InvalidCredentialsError):
            provider.complete_password_login(username=username, password=password)
        scrypt.assert_called_once()
        work.append({key: scrypt.call_args.kwargs[key] for key in ("n", "r", "p", "dklen", "maxmem")})
    assert work[0] == work[1] == work[2]
    assert basic._verify_password("dummy-password-for-constant-time-verify", basic._DUMMY_HASH)
    assert provider.complete_password_login(username="known", password="known-test-password").user_id == "known"
