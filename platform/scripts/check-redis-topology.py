#!/usr/bin/env python3
"""Deployment check of the Redis topology (task 1.7, ADR-002, Req 27.2). Python standard library only.

    python platform/scripts/check-redis-topology.py --profile production \
        --vault-addr https://vault.example:8200          # token from VAULT_TOKEN
    python platform/scripts/check-redis-topology.py --profile dev --broker-url ... --cache-url ...

Reads the two connection strings (from Vault kv/platform/redis/broker and kv/platform/redis/cache, field `url`, or
from the arguments) and fails when:
  - the two strings are identical (any profile): the broker and the cache must never be addressed the same way;
  - in any profile other than `dev`, both resolve to the same host and port: production and staging run two
    instances (`redis-broker` with noeviction, `redis-cache` with allkeys-lru). Local dev runs one instance and
    separates them by logical database (0 broker, 1 cache), which is allowed only in `dev`.
Hosts are compared by name and by resolved address. Credentials are never printed.
"""
from __future__ import annotations

import argparse
import json
import os
import socket
import sys
import urllib.request
from urllib.parse import urlsplit

BROKER_PATH = "platform/redis/broker"
CACHE_PATH = "platform/redis/cache"
PROFILES = ("dev", "staging", "production")


class TopologyError(Exception):
    pass


def endpoint(url: str) -> tuple[str, int, str]:
    parts = urlsplit(url)
    if parts.scheme not in ("redis", "rediss") or not parts.hostname:
        raise TopologyError(f"not a redis:// or rediss:// URL: {redact(url)}")
    db = (parts.path or "/0").lstrip("/") or "0"
    return parts.hostname.lower(), parts.port or 6379, db


def redact(url: str) -> str:
    parts = urlsplit(url)
    host = parts.hostname or "?"
    port = f":{parts.port}" if parts.port else ""
    user = f"{parts.username}:***@" if parts.username or parts.password else ""
    return f"{parts.scheme}://{user}{host}{port}{parts.path}"


def addresses(host: str, port: int) -> set[str]:
    try:
        return {info[4][0] for info in socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)}
    except socket.gaierror:
        return set()


def same_instance(a: tuple[str, int, str], b: tuple[str, int, str]) -> bool:
    if a[1] != b[1]:
        return False
    if a[0] == b[0]:
        return True
    return bool(addresses(a[0], a[1]) & addresses(b[0], b[1]))


def check(broker: str, cache: str, profile: str) -> list[str]:
    if profile not in PROFILES:
        raise TopologyError(f"unknown profile {profile!r}; expected one of {', '.join(PROFILES)}")
    problems = []
    if broker == cache:
        problems.append("the broker and cache connection strings are identical")
    b, c = endpoint(broker), endpoint(cache)
    if same_instance(b, c):
        if profile != "dev":
            problems.append(f"broker {redact(broker)} and cache {redact(cache)} resolve to the same host and port "
                            f"in profile {profile}; production and staging need two Redis instances (ADR-002)")
        elif b[2] == c[2]:
            problems.append("in dev the one Redis must use different logical databases for the broker and the cache")
    return problems


def vault_url(addr: str, token: str, path: str) -> str:
    req = urllib.request.Request(f"{addr.rstrip('/')}/v1/kv/data/{path}", headers={"X-Vault-Token": token})
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read())["data"]["data"]["url"]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--profile", required=True, choices=PROFILES)
    parser.add_argument("--broker-url")
    parser.add_argument("--cache-url")
    parser.add_argument("--vault-addr", help="read both strings from Vault (token from VAULT_TOKEN)")
    args = parser.parse_args(argv)
    try:
        if args.vault_addr:
            token = os.environ.get("VAULT_TOKEN")
            if not token:
                raise TopologyError("set VAULT_TOKEN to read the connection strings from Vault")
            broker, cache = vault_url(args.vault_addr, token, BROKER_PATH), vault_url(args.vault_addr, token, CACHE_PATH)
        elif args.broker_url and args.cache_url:
            broker, cache = args.broker_url, args.cache_url
        else:
            raise TopologyError("give --vault-addr, or both --broker-url and --cache-url")
        problems = check(broker, cache, args.profile)
    except (TopologyError, OSError, KeyError, ValueError) as e:
        print(f"check-redis-topology: ERROR: {e}", file=sys.stderr)
        return 2
    for p in problems:
        print(f"FAIL {p}")
    if problems:
        return 1
    print(f"check-redis-topology: OK ({args.profile}: broker {redact(broker)}, cache {redact(cache)})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
