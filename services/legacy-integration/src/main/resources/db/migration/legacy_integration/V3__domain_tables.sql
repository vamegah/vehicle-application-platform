-- legacy-integration domain tables (task 7.1; design "Data Models", ADR-012, ADR-016, ADR-018; decided by the user on 2026-12-05).
-- Runs as the `legacy_integration` role in its own schema. Every table carries tenant_id and is tenant-scoped through the shared
-- function of task 1.3 (forced row-level security, policy tenant_isolation). PostgreSQL holds document metadata and object keys only:
-- the PDF bytes are in the raw bucket and large extracted text in the text bucket (ADR-012). There is no document_text table and no
-- bytea or large-object column. All data is fictional.
--
-- document has one row per content version: a revised PDF of the same source document keeps its document_id (the canonicalDocumentId)
-- and gets a new row, because its raw object key and its extraction belong to the new content hash. The bucket of every object is
-- recorded on its row (the tenant's layout, shared or dedicated), so the stale-text cleanup and the layout-change refusal can read it.

-- The last checkpoint of a connector for a tenant (for example the last processed modification time of a source).
CREATE TABLE legacy_integration.connector_checkpoint (
    connector_name   text        NOT NULL CHECK (connector_name ~ '^[a-z][a-z0-9-]{0,63}$'),
    tenant_id        uuid        NOT NULL,
    checkpoint_value text        NOT NULL CHECK (length(checkpoint_value) BETWEEN 1 AND 1024),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (connector_name, tenant_id)
);
SELECT platform.enable_tenant_rls('legacy_integration.connector_checkpoint');

-- One run of a connector for a tenant, with its record counts (a JSON object of non-negative integers).
CREATE TABLE legacy_integration.connector_run (
    id             uuid        PRIMARY KEY,
    tenant_id      uuid        NOT NULL,
    connector_name text        NOT NULL CHECK (connector_name ~ '^[a-z][a-z0-9-]{0,63}$'),
    started_at     timestamptz NOT NULL DEFAULT now(),
    finished_at    timestamptz,
    record_counts  jsonb       NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(record_counts) = 'object'),
    outcome        text        NOT NULL DEFAULT 'running' CHECK (outcome IN ('running', 'succeeded', 'failed', 'partial')),
    CHECK ((outcome = 'running') = (finished_at IS NULL)),
    CHECK (finished_at IS NULL OR finished_at >= started_at)
);
CREATE INDEX connector_run_by_connector_idx ON legacy_integration.connector_run (tenant_id, connector_name, started_at DESC);
SELECT platform.enable_tenant_rls('legacy_integration.connector_run');

-- Document metadata, inserted only after the object upload succeeded (upload-then-commit). The key is fixed by the layout:
-- <tenant_id>/raw/documents/<document_id>/<content_sha256>.pdf in the tenant's raw bucket.
CREATE TABLE legacy_integration.document (
    tenant_id           uuid        NOT NULL,
    document_id         uuid        NOT NULL,
    content_sha256      text        NOT NULL CHECK (content_sha256 ~ '^[0-9a-f]{64}$'),
    object_bucket       text        NOT NULL,
    object_key          text        NOT NULL,
    content_type        text        NOT NULL CHECK (content_type = 'application/pdf'),
    size_bytes          bigint      NOT NULL CHECK (size_bytes > 0),
    source_system       text        NOT NULL CHECK (length(btrim(source_system)) BETWEEN 1 AND 64),
    source_document_key text        NOT NULL CHECK (length(btrim(source_document_key)) BETWEEN 1 AND 512),
    discovered_at       timestamptz NOT NULL,
    committed_at        timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, document_id, content_sha256),
    CHECK (object_bucket ~ '^autoreliance-raw-[a-z0-9]{2,8}$' OR object_bucket ~ ('^autoreliance-raw-[a-z0-9]{2,8}-' || tenant_id::text || '$')),
    CHECK (object_key = tenant_id::text || '/raw/documents/' || document_id::text || '/' || content_sha256 || '.pdf')
);
CREATE INDEX document_by_source_idx ON legacy_integration.document (tenant_id, source_system, source_document_key);
SELECT platform.enable_tenant_rls('legacy_integration.document');

-- The extraction of one document content version. The unique triple is the idempotency key. Text over the inline threshold is in
-- the tenant's text bucket at <tenant_id>/text/documents/<document_id>/<text_sha256>.txt; the text bucket, key, hash and size are
-- set together or not at all.
CREATE TABLE legacy_integration.document_extraction (
    id                 uuid        PRIMARY KEY,
    tenant_id          uuid        NOT NULL,
    document_id        uuid        NOT NULL,
    content_sha256     text        NOT NULL,
    status             text        NOT NULL DEFAULT 'queued' CHECK (status IN ('queued', 'running', 'extracted', 'failed')),
    failure_reason     text        CHECK (failure_reason IS NULL OR failure_reason ~ '^[a-z][a-z0-9-]{0,63}$'),
    attempts           integer     NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    extractor_version  text        CHECK (extractor_version IS NULL OR length(extractor_version) BETWEEN 1 AND 64),
    page_count         integer     CHECK (page_count IS NULL OR page_count >= 0),
    text_sha256        text        CHECK (text_sha256 IS NULL OR text_sha256 ~ '^[0-9a-f]{64}$'),
    text_size_bytes    bigint      CHECK (text_size_bytes IS NULL OR text_size_bytes >= 0),
    text_object_bucket text,
    text_object_key    text,
    event_id           uuid,
    started_at         timestamptz,
    finished_at        timestamptz,
    UNIQUE (tenant_id, document_id, content_sha256),
    FOREIGN KEY (tenant_id, document_id, content_sha256) REFERENCES legacy_integration.document (tenant_id, document_id, content_sha256),
    CHECK ((status = 'failed') = (failure_reason IS NOT NULL)),
    CHECK (status <> 'extracted' OR (text_sha256 IS NOT NULL AND text_size_bytes IS NOT NULL AND extractor_version IS NOT NULL
                                     AND page_count IS NOT NULL AND event_id IS NOT NULL AND finished_at IS NOT NULL)),
    CHECK ((text_object_bucket IS NULL) = (text_object_key IS NULL)),
    CHECK (text_object_key IS NULL OR (text_sha256 IS NOT NULL AND text_size_bytes IS NOT NULL)),
    CHECK (text_object_bucket IS NULL OR text_object_bucket ~ '^autoreliance-text-[a-z0-9]{2,8}$'
           OR text_object_bucket ~ ('^autoreliance-text-[a-z0-9]{2,8}-' || tenant_id::text || '$')),
    CHECK (text_object_key IS NULL OR text_object_key = tenant_id::text || '/text/documents/' || document_id::text || '/' || text_sha256 || '.txt'),
    CHECK (finished_at IS NULL OR started_at IS NULL OR finished_at >= started_at)
);
CREATE INDEX document_extraction_open_idx ON legacy_integration.document_extraction (tenant_id, status) WHERE status IN ('queued', 'running');
SELECT platform.enable_tenant_rls('legacy_integration.document_extraction');

-- The last contentHash the connector published per source record of the four ERP and MES topics; an unchanged record publishes
-- nothing (design "Source key strategy").
CREATE TABLE legacy_integration.source_record_published (
    tenant_id             uuid        NOT NULL,
    topic                 text        NOT NULL CHECK (topic IN ('erp.masterdata.changed', 'erp.purchaseorder.updated', 'mes.workorder.reported',
                                                                 'mes.quality.inspection.recorded')),
    natural_key           text        NOT NULL CHECK (length(natural_key) BETWEEN 3 AND 512),
    content_hash          text        NOT NULL CHECK (content_hash ~ '^[0-9a-f]{64}$'),
    source_record_version bigint      CHECK (source_record_version IS NULL OR source_record_version > 0),
    published_at          timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, topic, natural_key)
);
SELECT platform.enable_tenant_rls('legacy_integration.source_record_published');
