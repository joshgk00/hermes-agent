"""Read an Infisical Universal Auth source without a CLI subprocess."""

from __future__ import annotations

import json
import time
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, request, file_pointer, code, message, headers, new_url):
        return None


def _json_request(url: str, *, deadline: float, body: dict | None = None,
                  token: str = "") -> dict:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("Infisical request budget exhausted")
    headers = {"Accept": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    if body is not None:
        headers["Content-Type"] = "application/json"
    request = Request(url, data=json.dumps(body).encode() if body is not None else None, headers=headers)
    with build_opener(_NoRedirect()).open(request, timeout=min(remaining, 5.0)) as response:
        payload = response.read(1024 * 1024 + 1)
    if len(payload) > 1024 * 1024:
        raise ValueError("Infisical response exceeds size limit")
    result = json.loads(payload)
    if not isinstance(result, dict):
        raise ValueError("Infisical response must be an object")
    return result


def fetch_records(settings: dict[str, str], client_id: str, client_secret: str,
                  *, deadline: float) -> list[dict[str, str]]:
    """Use the CLI's v4 retrieval flags and local-over-import precedence.

    Authentication is fresh on each call. Tokens and values stay in memory;
    redirects are rejected so credentials cannot move to another origin.
    """
    domain = settings["INFISICAL_DOMAIN"].rstrip("/")
    parsed = urlsplit(domain)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.query or parsed.fragment:
        raise ValueError("Invalid Infisical API endpoint")
    api_base = domain if domain.endswith("/api") else domain + "/api"
    auth = _json_request(api_base + "/v1/auth/universal-auth/login", deadline=deadline,
                         body={"clientId": client_id, "clientSecret": client_secret})
    token = auth.get("accessToken")
    if not isinstance(token, str) or not token.strip() or any(char in token for char in "\r\n\x00"):
        raise ValueError("Infisical authentication returned no usable token")
    query = urlencode({"projectId": settings["INFISICAL_PROJECT_ID"],
                       "environment": settings["INFISICAL_ENV"], "secretPath": settings["INFISICAL_PATH"],
                       "includeImports": "true", "recursive": "false", "expandSecretReferences": "true",
                       "includePersonalOverrides": "true"})
    payload = _json_request(api_base + "/v4/secrets?" + query, deadline=deadline, token=token)
    records = payload.get("secrets")
    imports = payload.get("imports", [])
    if not isinstance(records, list) or not isinstance(imports, list):
        raise ValueError("Invalid Infisical secrets response")
    merged = _record_map(records)
    for imported in reversed(imports):
        if not isinstance(imported, dict) or not isinstance(imported.get("secrets"), list):
            raise ValueError("Invalid Infisical import")
        for name, value in _record_map(imported["secrets"]).items():
            merged.setdefault(name, value)
    return [{"secretKey": name, "secretValue": value} for name, value in merged.items()]


def _record_map(records: list) -> dict[str, str]:
    values = {}
    for record in records:
        if not isinstance(record, dict):
            raise ValueError("Invalid Infisical secret record")
        name, value = record.get("secretKey"), record.get("secretValue")
        if not isinstance(name, str) or not isinstance(value, str) or name in values:
            raise ValueError("Invalid or duplicate Infisical secret")
        values[name] = value
    return values
