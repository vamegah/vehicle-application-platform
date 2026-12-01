"""Task 1.7: the Redis topology deployment check and the scan for committed connection strings. No Docker.

Run: python -m unittest discover -s platform/tests -p "test_redis_topology.py"
"""
from __future__ import annotations

import importlib.util
import re
import subprocess
import sys
import unittest
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
REPO = PLATFORM.parent
SCRIPT = PLATFORM / "scripts" / "check-redis-topology.py"

spec = importlib.util.spec_from_file_location("check_redis_topology", SCRIPT)
topology = importlib.util.module_from_spec(spec)
spec.loader.exec_module(topology)

# A redis:// or rediss:// URL whose user-info holds a literal secret (not a ${VAR} reference).
COMMITTED_CONNECTION_STRING = re.compile(r"rediss?://[^\s/@'\"]*:(?!\$\{)[^\s@'\"]+@")
FIXTURE = "x" * 12


def url(host: str, port: int = 6379, db: int = 0, scheme: str = "redis") -> str:
    return f"{scheme}://svc:{FIXTURE}@{host}:{port}/{db}"


class TopologyCheck(unittest.TestCase):
    def test_production_fails_when_both_strings_share_host_and_port(self):
        problems = topology.check(url("redis.prod.internal", db=0), url("redis.prod.internal", db=1), "production")
        self.assertTrue(any("same host and port" in p for p in problems), problems)

    def test_staging_fails_when_names_differ_but_resolve_to_the_same_address(self):
        problems = topology.check(url("127.0.0.1"), url("localhost", db=1), "staging")
        self.assertTrue(any("same host and port" in p for p in problems), problems)

    def test_production_passes_with_two_instances(self):
        self.assertEqual(topology.check(url("redis-broker.autoreliance.svc"), url("redis-cache.autoreliance.svc"), "production"), [])

    def test_same_host_on_different_ports_is_two_instances(self):
        self.assertEqual(topology.check(url("redis.internal", 6379), url("redis.internal", 6380), "production"), [])

    def test_dev_allows_one_instance_with_two_logical_databases(self):
        self.assertEqual(topology.check(url("redis", db=0), url("redis", db=1), "dev"), [])

    def test_dev_fails_when_both_use_the_same_database(self):
        problems = topology.check(url("redis", db=0), url("redis", db=0) + "?x=1", "dev")
        self.assertTrue(any("different logical databases" in p for p in problems), problems)

    def test_identical_strings_fail_in_every_profile(self):
        for profile in topology.PROFILES:
            with self.subTest(profile=profile):
                self.assertIn("the broker and cache connection strings are identical",
                              topology.check(url("redis"), url("redis"), profile))

    def test_non_redis_url_is_an_error(self):
        with self.assertRaises(topology.TopologyError):
            topology.check("http://redis:6379", url("redis"), "dev")

    def test_command_line_exit_codes_and_no_credential_in_output(self):
        run = lambda *a: subprocess.run([sys.executable, str(SCRIPT), *a], capture_output=True, text=True)
        bad = run("--profile", "production", "--broker-url", url("r.internal"), "--cache-url", url("r.internal", db=1))
        self.assertEqual(bad.returncode, 1)
        good = run("--profile", "production", "--broker-url", url("redis-broker"), "--cache-url", url("redis-cache"))
        self.assertEqual(good.returncode, 0, good.stdout + good.stderr)
        for proc in (bad, good):
            self.assertNotIn(FIXTURE, proc.stdout + proc.stderr)
        self.assertEqual(run("--profile", "dev").returncode, 2)


class NoCommittedConnectionString(unittest.TestCase):
    def test_pattern_matches_a_literal_secret_and_not_a_reference(self):
        self.assertTrue(COMMITTED_CONNECTION_STRING.search(url("redis")))
        self.assertIsNone(COMMITTED_CONNECTION_STRING.search("redis://default:${REDIS_PASSWORD}@redis:6379/0"))
        self.assertIsNone(COMMITTED_CONNECTION_STRING.search("redis://redis:6379/0"))

    def test_no_committed_file_holds_a_redis_connection_string_with_a_secret(self):
        files = subprocess.run(["git", "ls-files", "-z"], cwd=REPO, capture_output=True, check=True).stdout.split(b"\0")
        own = {Path(__file__).resolve()}
        hits = []
        for rel in filter(None, files):
            path = REPO / rel.decode()
            if path.resolve() in own or not path.is_file() or path.stat().st_size > 2_000_000:
                continue
            text = path.read_bytes().decode("utf-8", errors="replace")
            if COMMITTED_CONNECTION_STRING.search(text):
                hits.append(rel.decode())
        self.assertEqual(hits, [])

    def test_no_kubernetes_manifest_holds_any_redis_url(self):
        for path in (PLATFORM / "k8s").rglob("*.yaml"):
            with self.subTest(manifest=path.relative_to(REPO).as_posix()):
                self.assertNotRegex(path.read_text(encoding="utf-8"), r"rediss?://")


if __name__ == "__main__":
    unittest.main()
