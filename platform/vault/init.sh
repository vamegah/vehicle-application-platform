#!/bin/sh
# Vault init job (task 1.2). Runs in the pinned hashicorp/vault image against the dev server.
# Idempotent: every step checks first and creates only what is missing, so `docker compose up` can run it again.
# It never prints a secret value (no `set -x`, `vault kv put` output shows metadata only).
#
# Seeds, for local development only:
#   - a transit key per seed tenant (transit/keys/tenant-<tenantId>)
#   - the KV version 2 mount `kv` (the layout read-back of task 7.15 needs KV v2 metadata)
#   - the gateway's Internal_Principal signing key (transit/keys/internal-principal, ed25519)
#   - kv/platform/redis/broker and kv/platform/redis/cache (one local Redis, logical DB 0 and 1)
#   - kv/platform/storage/settings (endpoint, region garage, path-style)
#   - kv/platform/storage/admin (backend garage, the Garage admin API URL and token) for the operator command storage-provision
#     (task 7.12b); no service policy reads it
#   - kv/platform/api/cursor-signing (kid, key: a random 32-byte HMAC key for list cursors, task 4.8; generated here and
#     never printed)
#   - kv/platform/postgres/<role> for each per-context login role of the PostgreSQL bootstrap (task 1.3)
#   - kv/tenants/<tenantId>/storage/legacy-integration and .../data-readiness (the two Garage keys, identical
#     for every seed tenant because Garage cannot scope keys by prefix: the named dev limitation, ADR-020)
#   - kv/tenants/<tenantId>/storage/layout = shared (no dedicated bucket in compose)
#   - kv/tenants/<tenantId>/identity/hmac (key: a random 32-byte HMAC-SHA256 key of the Entity_Resolver, task 6.2;
#     generated here once per tenant and never printed)
#   - per-service read-only policies and tokens (task 6.1): data-readiness reads the broker connection string, its
#     two PostgreSQL credentials, every tenant's identity key (task 6.2), and the public keys of the Internal_Principal
#     signer (a read of the transit key returns public keys only, task 6.7a), and the cursor signing key (task 6.7b); the token goes to
#     $SERVICE_AUTH_DIR/<service> on a shared volume, never to the log
#   - the integration-config policy and token (task 9.4 follow-up): the public keys of the Internal_Principal signer and (task 9.11a) the cursor key
#   - the storage-provision policy and token (task 7.12b): the token goes to $OPS_AUTH_DIR/storage-provision on a volume of its
#     own, which only the storage-provision service (compose profile ops) mounts
set -eu

: "${VAULT_ADDR:?}" "${VAULT_TOKEN:?}" "${SEED_TENANT_IDS:?}" "${REDIS_PASSWORD:?}"
: "${LEGACY_INTEGRATION_ACCESS_KEY_ID:?}" "${LEGACY_INTEGRATION_SECRET_ACCESS_KEY:?}"
: "${DATA_READINESS_ACCESS_KEY_ID:?}" "${DATA_READINESS_SECRET_ACCESS_KEY:?}"
: "${GARAGE_ADMIN_TOKEN:?}"
: "${PG_DATA_READINESS_PASSWORD:?}" "${PG_LEGACY_INTEGRATION_PASSWORD:?}" "${PG_INTEGRATION_PASSWORD:?}" "${PG_CONFIGURATION_PASSWORD:?}" "${PG_RELEASE_PASSWORD:?}" "${PG_AUDIT_PASSWORD:?}" "${PG_AUDIT_APP_PASSWORD:?}"
: "${PG_DATA_READINESS_RELAY_PASSWORD:?}" "${PG_LEGACY_INTEGRATION_RELAY_PASSWORD:?}" "${PG_INTEGRATION_RELAY_PASSWORD:?}" "${PG_CONFIGURATION_RELAY_PASSWORD:?}" "${PG_RELEASE_RELAY_PASSWORD:?}"

log() { echo "vault-init: $*"; }

i=0
until vault status >/dev/null 2>&1; do
  i=$((i + 1))
  [ "$i" -le 60 ] || { log "Vault did not become ready"; exit 1; }
  sleep 1
done

mounts=$(vault secrets list -format=json)
if ! printf '%s' "$mounts" | grep -q '"kv/"'; then
  vault secrets enable -path=kv -version=2 kv >/dev/null
  log "enabled KV version 2 at kv/"
fi
if ! vault read -format=json sys/mounts/kv | grep -Eq '"version": *"2"'; then
  log "the kv/ mount is not KV version 2"; exit 1
fi
if ! printf '%s' "$mounts" | grep -q '"transit/"'; then
  vault secrets enable transit >/dev/null
  log "enabled transit"
fi

ensure_transit_key() { # name type
  if vault read "transit/keys/$1" >/dev/null 2>&1; then return 0; fi
  vault write -f "transit/keys/$1" type="$2" >/dev/null
  log "created transit key $1 ($2)"
}

ensure_kv() { # path key=value...
  path=$1; shift
  if vault kv get -mount=kv "$path" >/dev/null 2>&1; then return 0; fi
  vault kv put -mount=kv "$path" "$@" >/dev/null
  log "wrote kv/$path"
}

ensure_transit_key internal-principal ed25519
ensure_kv platform/redis/broker url="redis://default:${REDIS_PASSWORD}@redis:6379/0"
ensure_kv platform/redis/cache url="redis://default:${REDIS_PASSWORD}@redis:6379/1"
ensure_kv platform/storage/settings endpoint="http://garage:3900" region="garage" pathStyle="true"
ensure_kv platform/storage/admin backend="garage" adminUrl="http://garage:3903" adminToken="${GARAGE_ADMIN_TOKEN}"
if ! vault kv get -mount=kv platform/api/cursor-signing >/dev/null 2>&1; then
  cursor_key=$(head -c 32 /dev/urandom | base64 | tr -d '\n')
  ensure_kv platform/api/cursor-signing kid="k1" key="$cursor_key"
  unset cursor_key
fi
ensure_kv platform/postgres/data_readiness username="data_readiness" password="${PG_DATA_READINESS_PASSWORD}" host="postgres" port="5432" database="autoreliance"
ensure_kv platform/postgres/legacy_integration username="legacy_integration" password="${PG_LEGACY_INTEGRATION_PASSWORD}" host="postgres" port="5432" database="autoreliance"
ensure_kv platform/postgres/integration username="integration" password="${PG_INTEGRATION_PASSWORD}" host="postgres" port="5432" database="autoreliance"
ensure_kv platform/postgres/configuration username="configuration" password="${PG_CONFIGURATION_PASSWORD}" host="postgres" port="5432" database="autoreliance"
ensure_kv platform/postgres/release username="release" password="${PG_RELEASE_PASSWORD}" host="postgres" port="5432" database="autoreliance"
ensure_kv platform/postgres/audit username="audit" password="${PG_AUDIT_PASSWORD}" host="postgres" port="5432" database="autoreliance"
ensure_kv platform/postgres/data_readiness_relay username="data_readiness_relay" password="${PG_DATA_READINESS_RELAY_PASSWORD}" host="postgres" port="5432" database="autoreliance"
ensure_kv platform/postgres/legacy_integration_relay username="legacy_integration_relay" password="${PG_LEGACY_INTEGRATION_RELAY_PASSWORD}" host="postgres" port="5432" database="autoreliance"
ensure_kv platform/postgres/integration_relay username="integration_relay" password="${PG_INTEGRATION_RELAY_PASSWORD}" host="postgres" port="5432" database="autoreliance"
ensure_kv platform/postgres/configuration_relay username="configuration_relay" password="${PG_CONFIGURATION_RELAY_PASSWORD}" host="postgres" port="5432" database="autoreliance"
ensure_kv platform/postgres/release_relay username="release_relay" password="${PG_RELEASE_RELAY_PASSWORD}" host="postgres" port="5432" database="autoreliance"
ensure_kv platform/postgres/audit_app username="audit_app" password="${PG_AUDIT_APP_PASSWORD}" host="postgres" port="5432" database="autoreliance"

for tenant in $SEED_TENANT_IDS; do
  ensure_transit_key "tenant-$tenant" aes256-gcm96
  ensure_kv "tenants/$tenant/storage/legacy-integration" \
    accessKeyId="$LEGACY_INTEGRATION_ACCESS_KEY_ID" secretAccessKey="$LEGACY_INTEGRATION_SECRET_ACCESS_KEY"
  ensure_kv "tenants/$tenant/storage/data-readiness" \
    accessKeyId="$DATA_READINESS_ACCESS_KEY_ID" secretAccessKey="$DATA_READINESS_SECRET_ACCESS_KEY"
  ensure_kv "tenants/$tenant/storage/layout" storage.layout="shared"
  if ! vault kv get -mount=kv "tenants/$tenant/identity/hmac" >/dev/null 2>&1; then
    identity_key=$(head -c 32 /dev/urandom | base64 | tr -d '\n')
    ensure_kv "tenants/$tenant/identity/hmac" key="$identity_key"
    unset identity_key
  fi
done

if [ -n "${SERVICE_AUTH_DIR:-}" ] && [ -d "$SERVICE_AUTH_DIR" ]; then
  vault policy write data-readiness - >/dev/null <<'EOF'
path "kv/data/platform/redis/broker" { capabilities = ["read"] }
path "kv/data/platform/postgres/data_readiness" { capabilities = ["read"] }
path "kv/data/platform/postgres/data_readiness_relay" { capabilities = ["read"] }
path "kv/data/tenants/+/identity/hmac" { capabilities = ["read"] }
path "transit/keys/internal-principal" { capabilities = ["read"] }
path "kv/data/platform/api/cursor-signing" { capabilities = ["read"] }
# Task 6.12b: the read-only object-store adapter. The settings, the tenant's own read-only credential and its layout entry;
# kv/tenants/+/storage/legacy-integration is deliberately absent (the read-write credential is never readable here).
path "kv/data/platform/storage/settings" { capabilities = ["read"] }
path "kv/data/tenants/+/storage/data-readiness" { capabilities = ["read"] }
path "kv/data/tenants/+/storage/layout" { capabilities = ["read"] }
EOF
  umask 022
  vault token create -orphan -policy=data-readiness -period=768h -display-name=data-readiness -field=token > "$SERVICE_AUTH_DIR/data-readiness.tmp"
  chmod 0444 "$SERVICE_AUTH_DIR/data-readiness.tmp"
  mv -f "$SERVICE_AUTH_DIR/data-readiness.tmp" "$SERVICE_AUTH_DIR/data-readiness"
  log "wrote the data-readiness Vault token (policy data-readiness)"
  # Task 7.2b: legacy-integration reads its connector credentials at run time. Task 7.7b: its read-write object-store adapter reads the
  # settings, the tenant's own read-write credential, and the layout entry; kv/tenants/+/storage/data-readiness and
  # kv/platform/storage/admin are deliberately absent. Task 7.6: its REST API verifies the Internal_Principal against the public keys
  # of the transit key internal-principal (never the signing operation) and signs cursors with the cursor key. Task 7.10: the
  # encryption guard reads each tenant's SSE-KMS key ARN and the shared one (none is seeded here: local key strategy none). Open item 6:
  # the Ceph RGW key check reads the metadata of the Transit keys autoreliance-<tenantId> (read only: no encrypt, decrypt, or update). Read only;
  # no path of another context.
  vault policy write legacy-integration - >/dev/null <<'EOF'
path "kv/data/tenants/+/connectors/*" { capabilities = ["read"] }
path "kv/data/platform/storage/settings" { capabilities = ["read"] }
path "kv/data/tenants/+/storage/legacy-integration" { capabilities = ["read"] }
path "kv/data/tenants/+/storage/layout" { capabilities = ["read"] }
path "transit/keys/internal-principal" { capabilities = ["read"] }
path "kv/data/platform/api/cursor-signing" { capabilities = ["read"] }
path "kv/data/tenants/+/storage/kms" { capabilities = ["read"] }
path "kv/data/platform/storage/kms" { capabilities = ["read"] }
path "transit/keys/autoreliance-*" { capabilities = ["read"] }
EOF
  vault token create -orphan -policy=legacy-integration -period=768h -display-name=legacy-integration -field=token > "$SERVICE_AUTH_DIR/legacy-integration.tmp"
  chmod 0444 "$SERVICE_AUTH_DIR/legacy-integration.tmp"
  mv -f "$SERVICE_AUTH_DIR/legacy-integration.tmp" "$SERVICE_AUTH_DIR/legacy-integration"
  log "wrote the legacy-integration Vault token (policy legacy-integration)"
  # Task 9.4 follow-up (decided by the user on 2026-12-22): the integration-config deployable (integration-intelligence and
  # configuration-assurance in one JVM, one token) verifies the Internal_Principal against the public keys of the transit key
  # internal-principal; task 9.11a: and reads the list cursor key. Nothing else: its database credentials stay in its environment.
  # Read only; no signing, no other key, no path of another context.
  vault policy write integration-config - >/dev/null <<'EOF'
path "transit/keys/internal-principal" { capabilities = ["read"] }
path "kv/data/platform/api/cursor-signing" { capabilities = ["read"] }
EOF
  vault token create -orphan -policy=integration-config -period=768h -display-name=integration-config -field=token > "$SERVICE_AUTH_DIR/integration-config.tmp"
  chmod 0444 "$SERVICE_AUTH_DIR/integration-config.tmp"
  mv -f "$SERVICE_AUTH_DIR/integration-config.tmp" "$SERVICE_AUTH_DIR/integration-config"
  log "wrote the integration-config Vault token (policy integration-config)"
fi
if [ -n "${OPS_AUTH_DIR:-}" ] && [ -d "$OPS_AUTH_DIR" ]; then
  # Task 7.12b: the operator command storage-provision reads the storage admin credential, the backend settings, and the tenant's
  # layout entry, and reads and writes only the tenant's two storage credentials. No other path, no list, no delete.
  vault policy write storage-provision - >/dev/null <<'EOF'
path "kv/data/platform/storage/admin" { capabilities = ["read"] }
path "kv/data/platform/storage/settings" { capabilities = ["read"] }
path "kv/data/tenants/+/storage/layout" { capabilities = ["read"] }
path "kv/data/tenants/+/storage/legacy-integration" { capabilities = ["read", "create", "update"] }
path "kv/data/tenants/+/storage/data-readiness" { capabilities = ["read", "create", "update"] }
EOF
  umask 077
  vault token create -orphan -policy=storage-provision -period=768h -display-name=storage-provision -field=token > "$OPS_AUTH_DIR/storage-provision.tmp"
  chmod 0444 "$OPS_AUTH_DIR/storage-provision.tmp"
  mv -f "$OPS_AUTH_DIR/storage-provision.tmp" "$OPS_AUTH_DIR/storage-provision"
  log "wrote the storage-provision Vault token (policy storage-provision)"
fi
log "done"
