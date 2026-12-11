"""The data-readiness conformance checks (test_storage_conformance.py) against an external backend (task 7.9d), for the pre-production runs
against Ceph RGW and AWS S3. The backend is the file named by STORAGE_CONFORMANCE_BACKEND (storage_conformance_targets.load_backend);
without it this module does not run: it is skipped as NOT RUN, no results file is written, and nothing is reported passed. Everything is
pre-provisioned with the production policies; the suite creates no bucket, key, or policy and deletes every object it wrote.
Results: target/storage-conformance/python-<name>.json."""
from __future__ import annotations
import os
from pathlib import Path
import pytest
import storage_conformance_targets as targets
from test_storage_conformance import (  # noqa: F401 - the same checks, collected here with this module's target
    results, test_adapter_refuses_foreign_buckets_and_keys, test_capability_flag, test_checksum_settings,
    test_garage_shared_layout_cross_tenant_gap_is_documented, test_negative_fixture_over_broad_data_readiness_grant,
    test_negative_fixture_over_broad_tenant_grant, test_operations, test_read_after_write, test_sha256_of_get,
    test_shared_layout_cross_tenant_mitigation_through_the_adapter, test_store_cross_tenant, test_store_raw_bucket_denial)
if not os.environ.get(targets.VARIABLE, "").strip():
    pytest.skip(f"NOT RUN: {targets.VARIABLE} is not set", allow_module_level=True)
@pytest.fixture(scope="module")
def target():
    t = targets.external_target(targets.load_backend(Path(os.environ[targets.VARIABLE]), os.environ))
    t.build_adapter()
    yield t
