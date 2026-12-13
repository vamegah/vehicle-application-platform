# Local development environment (`platform/`)

Task 1.2. All data is fictional.

## Start

```
python platform/scripts/init-env.py      # once: writes the untracked platform/.env with every local secret
cd platform
docker compose up -d                     # infrastructure, then the one-shot vault-init and garage-bootstrap jobs
docker compose ps -a                     # every service healthy; vault-init and garage-bootstrap exited 0
```

`docker compose down -v` removes the volumes. After `init-env.py --force` (new secrets), always run `down -v`, because Garage keeps the old keys on its volume.

## Components

| Service | Image (pinned in `DEPENDENCIES.lock.md`) | Host port (127.0.0.1 only) |
|---|---|---|
| postgres | PostgreSQL 16.16 with pgvector 0.8.7 (`vector` extension enabled in `autoreliance`); the bootstrap of task 1.3 creates the per-context schemas and roles | 5432 |
| kafka | Apache Kafka 3.9.2, single KRaft node, topic auto-creation off | 9094 (`localhost:9094`) |
| neo4j | Neo4j 5.26 Community | 7474, 7687 |
| redis | Redis 8.12, one instance, `noeviction`; DB 0 broker, DB 1 cache (ADR-002) | 6379 |
| garage | Garage v2.6.0, single node, region `garage`, path-style | 3900 (S3 API only) |
| vault | Vault 2.2.2 dev server (in memory) | 8200 |
| otel-collector | OpenTelemetry Collector contrib 0.166.0 | 4317, 4318, 13133 (health) |
| prometheus | Prometheus v3.16.0 | 9090 |
| grafana | Grafana 13.3.2, Prometheus datasource | 3000 |


## Deployables and profiles (task 1.6)

`python scripts/build` first: the images copy its jars and the Next.js standalone output (the Python images install from `pyproject.toml`). Compose builds them from the repository root with the Dockerfiles in `deployables/`.

| Profile | Services (host port, 127.0.0.1) | Contracted health route |
|---|---|---|
| `data-platform` | `data-readiness-api` (8100), `legacy-integration` (8101) | `/api/v1/data-readiness/health`, `/api/v1/legacy-integration/health` |
| `integration-config` | `integration-config` (8102), both contexts in one JVM | `/api/v1/integration-intelligence/health`, `/api/v1/configuration-assurance/health` |
| `release-assurance` | `release-assurance` (8103), `release-assurance-sidecar` (8104) | `/api/v1/release-assurance/health`, `/api/v1/release-assurance/internal/sidecar-health` |
| `api-gateway` | `api-gateway` (8106) | `/api/v1/api-gateway/health` |
| `audit-sink` | `audit-sink` (8105) | `/api/v1/audit/health` |
| `web` | `web` (3001) | `/` |

`postgres`, `kafka`, `vault`, and `vault-init` have no profile and always start; the other infrastructure has `infra` and `all`. `platform/.env` sets `COMPOSE_PROFILES=all`, so `docker compose up -d` starts everything. To run one deployable with only PostgreSQL, Kafka, and Vault: `COMPOSE_PROFILES=audit-sink docker compose up -d`. The `data-readiness` worker and beat workloads joined compose with task 6.1, and the consumer with task 6.12b. `data-readiness-consumer` (profile `data-platform`, no host port) runs `python -m app.data_readiness.consumer`: five consumer groups, each in its own thread with its own Kafka consumer and `dlt.<group>` topic (`data-readiness-document` on `document.text.extracted` with the read-only text-bucket adapter, and `data-readiness-erp-masterdata`, `data-readiness-erp-purchaseorder`, `data-readiness-mes-workorder` and `data-readiness-mes-quality` on the four ERP and MES topics), so a failing topic never holds up another, and the same health route as the API on its own port 8000. It starts with only PostgreSQL, Kafka, and Vault, reads the layout of the tenants in `AUTORELIANCE_AUTHORIZED_TENANTS` from Vault once, and holds no credential and makes no call for `legacy-integration`; the identity events it writes reach Kafka through the worker's outbox relay.

Local note: an antivirus that re-signs HTTPS (for example Norton Web/Mail Shield) makes `pip install` inside the Python image builds fail with `CERTIFICATE_VERIFY_FAILED`, because containers do not trust its root. CI is not affected.
## Secrets

Every secret is generated into `platform/.env` by `scripts/init-env.py` and reaches containers through compose variables. `env.template` lists the names only. No secret is in a committed file, an image, or a log: the Vault dev server's printed root token and unseal key are redacted, and the smoke test checks files, logs, and image layers. Garage logs access key IDs per request; they are identifiers, not secrets.

## Init jobs

Both jobs are idempotent and run on every `docker compose up`.

- `vault-init` (`vault/init.sh`) enables the KV version 2 mount `kv/` and transit, and creates what is missing: a transit key per seed tenant (`tenant-<tenantId>`), the gateway's Internal_Principal signing key (`internal-principal`, ed25519), `kv/platform/redis/broker` and `kv/platform/redis/cache`, `kv/platform/storage/settings` (endpoint `http://garage:3900`, region `garage`, path-style), `kv/platform/storage/admin` (backend `garage`, the Garage admin API URL and token, for the operator command `storage-provision` of task 7.12b; no service policy reads it), and for each seed tenant `kv/tenants/<tenantId>/storage/legacy-integration`, `.../data-readiness`, and `.../layout` (`storage.layout=shared`). No KMS key is seeded (local key strategy `none`, ADR-015). It also writes `kv/platform/postgres/<role>` (username, password, host, port, database) for each PostgreSQL login role. It writes two per-service Vault tokens to the `vault-tokens` volume, each with a read-only policy on its own paths: `data-readiness` and `legacy-integration` (task 7.2b: `kv/tenants/+/connectors/*`, the connector credentials read at run time; task 7.7b: `kv/platform/storage/settings`, `kv/tenants/+/storage/legacy-integration`, and `kv/tenants/+/storage/layout` for its read-write object-store adapter, never the data-readiness credential; task 7.6: `transit/keys/internal-principal` (public keys only) and `kv/platform/api/cursor-signing` for its REST API; task 7.10: `kv/tenants/+/storage/kms` and `kv/platform/storage/kms`, the SSE-KMS key ARNs read by its encryption guard, none of which is seeded). No connector credential is seeded: a connector's credential is written to `kv/tenants/<tenantId>/connectors/<connectorName>` when the connector is configured. It also writes a third token, `storage-provision`, to its own volume `vault-ops-tokens`, with a policy that reads `kv/platform/storage/admin`, `kv/platform/storage/settings`, and `kv/tenants/+/storage/layout`, and reads and writes only `kv/tenants/+/storage/legacy-integration` and `.../data-readiness` (task 7.12b).
- `storage-provision` (profile `ops`, never started by `up`) runs the dedicated-bucket provisioning command from the `legacy-integration` image: `docker compose --profile ops run --rm storage-provision --tenant <tenantId> --operator <principal>`. It is the only service that mounts `vault-ops-tokens`. Exit 0: provisioned or already provisioned; 2: refused; 1: failed. See the approval path in `docs/storage-conformance.md`.
- `kafka-init` (task 6.11) creates every Kafka topic of the contracts, because the broker does not create topics itself: one line per topic in `kafka/topics.txt` (`<topic> <partitions>`), kept equal to `contracts/asyncapi` by `contracts/tests/test_asyncapi_kafka_topics.py`. It creates only the missing topics, so a repeat takes a few seconds; the first start takes about a minute (one JVM per topic). Services that use Kafka wait for it.
- `data-readiness-migrate` (task 6.11, profile `data-platform`) runs `python -m app.data_readiness.migrate`: the Alembic migrations of data-readiness, as the `data_readiness` role with its credential from Vault. The API, the worker, and the beat wait for it. A repeat is a no-op.
- `garage-bootstrap` (`garage/bootstrap.sh`) runs in the pinned Vault image and drives Garage's admin API v2 (the Garage image has no shell, and `garage key import` fails with 409 on a repeat). It creates exactly two buckets, `autoreliance-raw-dev` and `autoreliance-text-dev`, imports the two keys from `platform/.env`, grants `legacy-integration` read and write on both buckets, and grants `data-readiness` read on the text bucket only.

Seed tenants (fictional, key prefixes, never buckets): `0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d` and `7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910`.

## PostgreSQL bootstrap (task 1.3)

On the first start of an empty volume, `postgres/initdb/02-bootstrap.sh` runs `postgres/bootstrap/bootstrap.sql` (psql, idempotent): one schema and one login role per context (`data_readiness`, `legacy_integration`, `integration`, `configuration`, `release`, `audit`), each owning its schema and denied every other schema, plus `audit_app` with `INSERT, SELECT` only on the audit tables. Migrations make a table tenant-scoped with `SELECT platform.enable_tenant_rls('<schema>.<table>');`. The passwords are the `PG_*_PASSWORD` values in `platform/.env`. The Testcontainers tests are in `postgres/bootstrap-tests` (run by `python scripts/build`).

## Known dev-only limitation (ADR-020)

Garage scopes access keys per bucket, not per key prefix. In this environment:

- raw-versus-text separation **is** enforced by the store: raw and text are separate buckets, and the `data-readiness` key has no access to the raw bucket (403 on `GetObject` and `ListBucket`) and cannot write the text bucket (403);
- tenant-within-text isolation is **not** enforced by the store: the `data-readiness` key can read another tenant's prefix in the shared text bucket. The adapter tenant-prefix check (task 7.7) and the CI cross-tenant test (task 7.9) are the only barrier here.

The smoke test records the cross-tenant read as an expected result, so a backend change that fixes it is noticed. Authoritative proof of prefix-scoped isolation runs against AWS S3 and Ceph RGW before production.

## Tests

```
python -m unittest discover -s platform/tests -p "test_compose_static.py"         # no Docker
pip install -r platform/tests/requirements.txt
AR_COMPOSE_SMOKE=1 python -m unittest discover -s platform/tests -p "test_compose_smoke.py" -v
```

CI runs both in `.github/workflows/compose.yml`.
