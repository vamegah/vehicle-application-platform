"""Task 7.9d unit tests (no Docker) of the external-backend file as the Python suite reads it (the rules of the Java ExternalBackend):
a complete file loads with the credentials from the named environment variables; a missing item, an http endpoint for a backend declared
production, a secret written into the file, a value that is not a variable name, an unknown credential, a repeated tenant, or an unset
variable is refused with every problem listed, and the message never holds a secret."""
from __future__ import annotations
import copy
import json
import uuid
import pytest
import storage_conformance_targets as targets
def complete() -> tuple[dict, dict]:
    environ, creds = {}, {}
    for n, key in enumerate(targets.REQUIRED, start=1):
        creds[key] = {"accessKeyIdEnv": f"K_{n}", "secretAccessKeyEnv": f"S_{n}"}
        environ[f"K_{n}"], environ[f"S_{n}"] = f"FICTIONALKEY{n}", f"fictional-secret-{n}"
    backend = {"name": "aws-s3-staging", "production": True, "endpoint": "https://s3.example.invalid", "region": "eu-central-1",
               "pathStyle": False, "prefixPolicies": True, "env": "stg",
               "tenants": {"a": str(uuid.uuid4()), "b": str(uuid.uuid4()), "dedicated": str(uuid.uuid4())}, "credentials": creds}
    return backend, environ
def load(tmp_path, backend: dict, environ: dict) -> dict:
    path = tmp_path / f"{uuid.uuid4()}.json"
    path.write_text(json.dumps(backend), encoding="utf-8")
    return targets.load_backend(path, environ)
def test_a_complete_file_loads_with_the_credentials_from_the_named_variables(tmp_path):
    backend, environ = complete()
    config = load(tmp_path, backend, environ)
    assert config["prefixPolicies"] is True and config["pathStyle"] is False
    assert set(config["credentials"]) == set(targets.REQUIRED)
    assert config["credentials"]["legacy-integration:a"] == ("FICTIONALKEY1", "fictional-secret-1")
    target = targets.external_target(config)
    assert target.suite == "python-aws-s3-staging" and "production backend type" in target.evidence
    assert target.scenarios["dedicated"].text_bucket == f"autoreliance-text-stg-{backend['tenants']['dedicated']}"
@pytest.mark.parametrize("change,message", [
    (lambda b, e: b["credentials"].pop("negative:tenant-b-over-broad"), "credentials.negative:tenant-b-over-broad: missing"),
    (lambda b, e: b.pop("prefixPolicies"), "prefixPolicies: required"),
    (lambda b, e: b.update(endpoint="http://s3.example.invalid"), "a backend declared production is reached over https"),
    (lambda b, e: b["credentials"]["data-readiness:a"].update(secretAccessKey="written-into-the-file"), "a secret is never written into the file"),
    (lambda b, e: b["credentials"]["data-readiness:b"].update(accessKeyIdEnv="AKIAFICTIONAL/not a variable"), "names of environment variables"),
    (lambda b, e: b["credentials"].update({"legacy-integration:c": {"accessKeyIdEnv": "X", "secretAccessKeyEnv": "Y"}}), "not a credential of the suite"),
    (lambda b, e: b["tenants"].update(b=b["tenants"]["a"]), "three different tenants"),
    (lambda b, e: e.pop("S_3"), "are not both set"),
    (lambda b, e: b.update(env="Staging-1"), "env: 2 to 8 lowercase letters or digits"),
])
def test_every_problem_is_refused_and_listed(tmp_path, change, message):
    backend, environ = complete()
    backend, environ = copy.deepcopy(backend), dict(environ)
    change(backend, environ)
    with pytest.raises(ValueError) as refused:
        load(tmp_path, backend, environ)
    assert message in str(refused.value)
    assert "fictional-secret" not in str(refused.value)
