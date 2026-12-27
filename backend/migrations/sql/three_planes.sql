CREATE SCHEMA IF NOT EXISTS control;

CREATE SCHEMA knowledge;

CREATE SCHEMA runtime;

CREATE TABLE control.tenants (
    tenant_id TEXT NOT NULL,
    name TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'active',
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id),
    CHECK (status IN ('active', 'suspended', 'archived'))
);

CREATE TABLE control.principals (
    tenant_id TEXT NOT NULL,
    principal_id TEXT NOT NULL,
    principal_kind TEXT NOT NULL DEFAULT 'user',
    username TEXT NOT NULL,
    username_key TEXT NOT NULL,
    password_hash TEXT NOT NULL,
    roles TEXT[] NOT NULL DEFAULT ARRAY['employee']::TEXT[],
    scopes TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    allowed_kb_ids TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    attributes JSONB NOT NULL DEFAULT '{}'::JSONB,
    status TEXT NOT NULL DEFAULT 'active',
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, principal_id),
    FOREIGN KEY (tenant_id) REFERENCES control.tenants (tenant_id),
    UNIQUE (tenant_id, username_key),
    CHECK (username_key <> ''),
    CHECK (principal_kind IN ('user', 'service', 'system')),
    CHECK (status IN ('active', 'disabled', 'locked'))
);

CREATE TABLE control.auth_sessions (
    tenant_id TEXT NOT NULL,
    token_digest TEXT NOT NULL,
    principal_id TEXT NOT NULL,
    csrf_token TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    expires_at TIMESTAMPTZ NOT NULL,
    revoked_at TIMESTAMPTZ,
    PRIMARY KEY (tenant_id, token_digest),
    FOREIGN KEY (tenant_id, principal_id) REFERENCES control.principals (tenant_id, principal_id)
);

CREATE TABLE control.policies (
    tenant_id TEXT NOT NULL,
    policy_version TEXT NOT NULL,
    rules_jsonb JSONB NOT NULL,
    active BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, policy_version),
    FOREIGN KEY (tenant_id) REFERENCES control.tenants (tenant_id)
);

CREATE TABLE control.scene_releases (
    tenant_id TEXT NOT NULL,
    scene_id TEXT NOT NULL,
    scene_version TEXT NOT NULL,
    manifest_jsonb JSONB NOT NULL DEFAULT '{}'::JSONB,
    status TEXT NOT NULL DEFAULT 'active',
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, scene_id, scene_version),
    FOREIGN KEY (tenant_id) REFERENCES control.tenants (tenant_id),
    CHECK (status IN ('draft', 'active', 'retiring', 'retired'))
);

CREATE TABLE control.kbs (
    tenant_id TEXT NOT NULL,
    kb_id TEXT NOT NULL,
    name TEXT NOT NULL,
    active_index_version TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, kb_id),
    FOREIGN KEY (tenant_id) REFERENCES control.tenants (tenant_id)
);

CREATE TABLE control.kb_index_versions (
    tenant_id TEXT NOT NULL,
    kb_id TEXT NOT NULL,
    index_version TEXT NOT NULL,
    embedding_model TEXT NOT NULL,
    dim INTEGER NOT NULL,
    status TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, kb_id, index_version),
    FOREIGN KEY (tenant_id, kb_id) REFERENCES control.kbs (tenant_id, kb_id),
    CHECK (dim > 0),
    CHECK (status IN ('building', 'active', 'retiring', 'retired'))
);

CREATE TABLE control.audit_logs (
    tenant_id TEXT NOT NULL,
    audit_id TEXT NOT NULL,
    principal_id TEXT,
    actor_id TEXT,
    action TEXT NOT NULL,
    target TEXT NOT NULL,
    result TEXT NOT NULL,
    request_id TEXT,
    payload_jsonb JSONB NOT NULL DEFAULT '{}'::JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, audit_id),
    FOREIGN KEY (tenant_id) REFERENCES control.tenants (tenant_id)
);

CREATE TABLE knowledge.documents (
    tenant_id TEXT NOT NULL,
    kb_id TEXT NOT NULL,
    doc_id TEXT NOT NULL,
    title TEXT NOT NULL,
    storage_key TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    deleted_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, kb_id, doc_id),
    FOREIGN KEY (tenant_id, kb_id) REFERENCES control.kbs (tenant_id, kb_id),
    UNIQUE (tenant_id, kb_id, sha256),
    CHECK (status IN ('pending', 'queued', 'processing', 'ok', 'failed'))
);

CREATE TABLE knowledge.chunks (
    tenant_id TEXT NOT NULL,
    kb_id TEXT NOT NULL,
    index_version TEXT NOT NULL,
    doc_id TEXT NOT NULL,
    chunk_id TEXT NOT NULL,
    text TEXT NOT NULL,
    metadata_jsonb JSONB NOT NULL DEFAULT '{}'::JSONB,
    embedding vector,
    tsv tsvector,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, kb_id, index_version, chunk_id),
    FOREIGN KEY (tenant_id, kb_id, index_version) REFERENCES control.kb_index_versions (tenant_id, kb_id, index_version),
    FOREIGN KEY (tenant_id, kb_id, doc_id) REFERENCES knowledge.documents (tenant_id, kb_id, doc_id)
);

CREATE TABLE runtime.chat_sessions (
    tenant_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    principal_id TEXT NOT NULL,
    active_run_id TEXT,
    title TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, session_id),
    FOREIGN KEY (tenant_id, principal_id) REFERENCES control.principals (tenant_id, principal_id)
);

CREATE TABLE runtime.runs (
    tenant_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    session_id TEXT,
    principal_id TEXT NOT NULL,
    mode TEXT NOT NULL DEFAULT 'live',
    status TEXT NOT NULL,
    state_version INTEGER NOT NULL DEFAULT 0,
    snapshot_id TEXT,
    checkpoint_id TEXT,
    last_seq INTEGER NOT NULL DEFAULT 0,
    lease_owner TEXT,
    lease_until TIMESTAMPTZ,
    fencing_token BIGINT NOT NULL DEFAULT 0,
    cancel_requested BOOLEAN NOT NULL DEFAULT FALSE,
    idempotency_key TEXT,
    result_payload JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, run_id),
    UNIQUE (tenant_id, idempotency_key),
    FOREIGN KEY (tenant_id, principal_id) REFERENCES control.principals (tenant_id, principal_id),
    FOREIGN KEY (tenant_id, session_id) REFERENCES runtime.chat_sessions (tenant_id, session_id),
    CHECK (mode IN ('live', 'resume', 'offline_replay')),
    CHECK (status IN ('queued', 'running', 'waiting_approval', 'reconciling', 'manual_review', 'blocked_version', 'succeeded', 'failed', 'cancelled'))
);

CREATE TABLE runtime.run_snapshots (
    tenant_id TEXT NOT NULL,
    snapshot_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    manifest_jsonb JSONB NOT NULL,
    manifest_digest TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, snapshot_id),
    FOREIGN KEY (tenant_id, run_id) REFERENCES runtime.runs (tenant_id, run_id)
);

CREATE TABLE runtime.snapshot_refs (
    tenant_id TEXT NOT NULL,
    snapshot_id TEXT NOT NULL,
    ref_kind TEXT NOT NULL,
    ref_key TEXT NOT NULL,
    ref_version TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, snapshot_id, ref_kind, ref_key, ref_version),
    FOREIGN KEY (tenant_id, snapshot_id) REFERENCES runtime.run_snapshots (tenant_id, snapshot_id)
);

CREATE TABLE runtime.run_checkpoint_refs (
    tenant_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    checkpoint_id TEXT NOT NULL,
    state_version INTEGER NOT NULL,
    thread_id TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, run_id, checkpoint_id),
    UNIQUE (tenant_id, run_id, state_version),
    FOREIGN KEY (tenant_id, run_id) REFERENCES runtime.runs (tenant_id, run_id)
);

CREATE TABLE runtime.run_signals (
    tenant_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    signal_id TEXT NOT NULL,
    interrupt_id TEXT,
    kind TEXT NOT NULL,
    payload_jsonb JSONB NOT NULL DEFAULT '{}'::JSONB,
    consumed_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, run_id, signal_id),
    FOREIGN KEY (tenant_id, run_id) REFERENCES runtime.runs (tenant_id, run_id),
    CHECK (kind IN ('approval', 'human_input', 'reconcile_result'))
);

CREATE TABLE runtime.run_events (
    tenant_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    state_version INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    payload_jsonb JSONB NOT NULL DEFAULT '{}'::JSONB,
    visibility TEXT NOT NULL DEFAULT 'client',
    causality_id TEXT,
    attempt INTEGER NOT NULL DEFAULT 0,
    published_at TIMESTAMPTZ,
    dead_lettered_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, run_id, seq),
    FOREIGN KEY (tenant_id, run_id) REFERENCES runtime.runs (tenant_id, run_id),
    CHECK (seq >= 1),
    CHECK (visibility IN ('client', 'internal'))
);

CREATE TABLE runtime.approvals (
    tenant_id TEXT NOT NULL,
    approval_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    principal_id TEXT NOT NULL,
    tool_name TEXT NOT NULL,
    tool_version TEXT NOT NULL,
    target_resource TEXT NOT NULL,
    canonical_args_hash TEXT NOT NULL,
    operation_id TEXT NOT NULL,
    status TEXT NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    decided_by TEXT,
    decided_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, approval_id),
    FOREIGN KEY (tenant_id, run_id) REFERENCES runtime.runs (tenant_id, run_id),
    FOREIGN KEY (tenant_id, principal_id) REFERENCES control.principals (tenant_id, principal_id),
    CHECK (status IN ('pending', 'approved', 'rejected', 'expired', 'consumed', 'invalidated'))
);

CREATE TABLE runtime.operation_ledger (
    tenant_id TEXT NOT NULL,
    operation_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    logical_step TEXT NOT NULL,
    tool_name TEXT NOT NULL,
    tool_version TEXT NOT NULL,
    target_resource TEXT NOT NULL,
    canonical_args_hash TEXT NOT NULL,
    approval_id TEXT,
    fencing_token BIGINT NOT NULL,
    status TEXT NOT NULL,
    provider_ref TEXT,
    result_payload JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, operation_id),
    UNIQUE (tenant_id, run_id, logical_step),
    FOREIGN KEY (tenant_id, run_id) REFERENCES runtime.runs (tenant_id, run_id),
    FOREIGN KEY (tenant_id, approval_id) REFERENCES runtime.approvals (tenant_id, approval_id),
    CHECK (status IN ('intent', 'in_flight', 'succeeded', 'failed', 'unknown', 'manual_review'))
);

CREATE INDEX auth_sessions_digest_idx ON control.auth_sessions (token_digest);
CREATE INDEX auth_sessions_principal_idx
    ON control.auth_sessions (tenant_id, principal_id, revoked_at);
CREATE INDEX auth_sessions_expires_idx ON control.auth_sessions (tenant_id, expires_at);
CREATE UNIQUE INDEX policies_active_tenant_idx ON control.policies (tenant_id) WHERE active;
CREATE INDEX audit_logs_created_idx ON control.audit_logs (tenant_id, created_at DESC);
CREATE INDEX audit_logs_principal_idx
    ON control.audit_logs (tenant_id, principal_id, created_at DESC);
CREATE INDEX chunks_tsv_idx ON knowledge.chunks USING GIN (tsv);
CREATE INDEX chunks_document_idx
    ON knowledge.chunks (tenant_id, kb_id, index_version, doc_id);
CREATE INDEX runs_lease_idx ON runtime.runs (status, lease_until) WHERE status = 'running';
CREATE INDEX snapshot_refs_resource_idx
    ON runtime.snapshot_refs (tenant_id, ref_kind, ref_key, ref_version);

CREATE FUNCTION control.prevent_audit_log_mutation() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'control.audit_logs is append-only';
END;
$$;

CREATE TRIGGER audit_logs_append_only
    BEFORE UPDATE OR DELETE ON control.audit_logs
    FOR EACH ROW EXECUTE FUNCTION control.prevent_audit_log_mutation();
