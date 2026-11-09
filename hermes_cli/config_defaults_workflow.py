"""Defaults for the retained infrastructure coordination contract."""

INFRASTRUCTURE_RELIABILITY = {
    "enabled": False,
    "adoption_cutoff": None,
    "profiles": [],
    "evidence_max_age_seconds": 900,
    "approval_ttl_seconds": 900,
    "approval_request_ttl_seconds": 3600,
    "delegation": {
        "enabled": False, "issuer_profiles": [], "routes": [],
        "mandate_reference": "", "ttl_seconds": 3600,
        "multi_phase_routes": [], "attested_phase_routes": [],
    },
    "max_attempts": 2,
    "route_access_modes": {},
    "route_local_code": {},
    "routes": {},
}


def _aux(timeout, *, reasoning_effort=True, **extra):
    """Standard auxiliary-task model block (see DEFAULT_CONFIG["auxiliary"]).

    reasoning_effort=False omits that key (MoA blocks configure depth per slot);
    ``extra`` keys are appended after the standard ones.
    """
    d = {"provider": "auto", "model": "", "base_url": "", "api_key": "", "timeout": timeout, "extra_body": {}}
    if reasoning_effort:
        d["reasoning_effort"] = ""
    d.update(extra)
    return d
