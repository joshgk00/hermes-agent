"""The direct transport preserves Infisical CLI import and request semantics."""

import time
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlsplit

import pytest

from agent.secret_sources import infisical_http


def test_fresh_auth_and_cli_import_precedence(monkeypatch):
    requests = []
    settings = {"INFISICAL_DOMAIN": "https://vault.example/api", "INFISICAL_PROJECT_ID": "project",
                "INFISICAL_ENV": "prod", "INFISICAL_PATH": "/agent"}

    def request(url, **kwargs):
        requests.append((url, kwargs))
        if url.endswith("/login"):
            return {"accessToken": "fresh-token"}
        return {"secrets": [{"secretKey": "LOCAL", "secretValue": "local-value"}], "imports": [
            {"secrets": [{"secretKey": "IMPORTED", "secretValue": "older"}]},
            {"secrets": [{"secretKey": "LOCAL", "secretValue": "ignored"},
                         {"secretKey": "IMPORTED", "secretValue": "newer\nmultiline"}]},
        ]}

    monkeypatch.setattr(infisical_http, "_json_request", request)
    result = infisical_http.fetch_records(settings, "client", "client-secret", deadline=time.monotonic() + 5)
    assert {record["secretKey"]: record["secretValue"] for record in result} == {"LOCAL": "local-value", "IMPORTED": "newer\nmultiline"}
    assert requests[0][1]["body"] == {"clientId": "client", "clientSecret": "client-secret"}
    assert requests[1][1]["token"] == "fresh-token"
    assert parse_qs(urlsplit(requests[1][0]).query) == {
        "projectId": ["project"], "environment": ["prod"], "secretPath": ["/agent"],
        "includeImports": ["true"], "recursive": ["false"], "expandSecretReferences": ["true"],
        "includePersonalOverrides": ["true"],
    }


def test_invalid_auth_stops_before_secret_request(monkeypatch):
    calls = []

    def request(url, **kwargs):
        calls.append(url)
        return {"accessToken": "token\nwith-header-injection"}

    monkeypatch.setattr(infisical_http, "_json_request", request)
    with pytest.raises(ValueError):
        infisical_http.fetch_records({"INFISICAL_DOMAIN": "https://vault.example"}, "client", "secret", deadline=time.monotonic() + 5)
    assert len(calls) == 1


def test_transport_rejects_redirects_with_credentials():
    received = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            received.append(self.path)
            self.send_response(307)
            self.send_header("Location", "/must-not-receive-credentials")
            self.end_headers()

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    worker = threading.Thread(target=server.serve_forever, daemon=True)
    worker.start()
    try:
        with pytest.raises(HTTPError) as error:
            infisical_http._json_request(f"http://127.0.0.1:{server.server_port}/login",
                                        deadline=time.monotonic() + 5, body={"clientSecret": "fixture-secret"})
        assert error.value.code == 307
        assert received == ["/login"]
    finally:
        server.shutdown()
        server.server_close()
        worker.join(timeout=2)
