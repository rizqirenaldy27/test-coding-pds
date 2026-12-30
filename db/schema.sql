-- =============================================================================
-- docproc schema (PostgreSQL 13+)
--
-- Based on the schema from the brief. Every addition is marked "ADDED" with
-- the reason next to it. The application (pgrepo) and db/queries.sql rely on
-- these additions.
-- =============================================================================

CREATE TABLE IF NOT EXISTS batches (
    id              BIGSERIAL    PRIMARY KEY,
    batch_no        VARCHAR(64)  NOT NULL UNIQUE,          -- UNIQUE = CreateBatch idempotency
    -- Derived from the documents (see queries.sql #2/#3); kept for reporting.
    status          VARCHAR(32)  NOT NULL DEFAULT 'PENDING',
    total_documents INT          NOT NULL DEFAULT 0,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),

    -- ADDED: reject typos such as 'DONE' at the database level.
    CONSTRAINT batches_status_check
        CHECK (status IN ('PENDING', 'IN_PROGRESS', 'COMPLETED')),
    -- ADDED: a negative total is always a bug.
    CONSTRAINT batches_total_documents_check
        CHECK (total_documents >= 0)
);

CREATE TABLE IF NOT EXISTS documents (
    id            BIGSERIAL    PRIMARY KEY,
    batch_id      BIGINT       NOT NULL REFERENCES batches(id),
    document_no   VARCHAR(64)  NOT NULL,
    payload       JSONB        NOT NULL,
    status        VARCHAR(16)  NOT NULL DEFAULT 'PENDING'
                  CHECK (status IN ('PENDING', 'PROCESSING', 'SUCCESS', 'FAILED')),
    attempt_count INT          NOT NULL DEFAULT 0,
    max_attempts  INT          NOT NULL DEFAULT 3,
    last_error    TEXT,
    next_retry_at TIMESTAMPTZ,
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ  NOT NULL DEFAULT now(),

    -- ADDED: lease. Set when a worker claims the document (PENDING ->
    -- PROCESSING), cleared when it leaves PROCESSING. A PROCESSING row whose
    -- locked_at is older than the lease timeout is "stuck" (worker crashed,
    -- callback never came) and is recovered (queries.sql R3).
    locked_at     TIMESTAMPTZ,

    UNIQUE (batch_id, document_no),

    -- ADDED: the retry limit is enforced by the database too, so even a buggy
    -- worker cannot make a 4th attempt.
    CONSTRAINT documents_attempts_check
        CHECK (max_attempts > 0 AND attempt_count >= 0 AND attempt_count <= max_attempts),
    -- ADDED: a PROCESSING row must have a lease; other rows must not.
    CONSTRAINT documents_lease_check
        CHECK ((status = 'PROCESSING') = (locked_at IS NOT NULL))
);

CREATE TABLE IF NOT EXISTS document_callbacks (
    id          BIGSERIAL     PRIMARY KEY,
    document_id BIGINT        NOT NULL REFERENCES documents(id),
    callback_id VARCHAR(128)  NOT NULL,
    status      VARCHAR(16)   NOT NULL,
    payload     JSONB,
    received_at TIMESTAMPTZ   NOT NULL DEFAULT now(),

    -- ADDED: free text from the Principal (also inside payload, but a column
    -- is easier to read in support queries).
    message     TEXT,
    -- ADDED: audit. true = this callback changed the document status;
    -- false = recorded but ignored (e.g. late FAILED after SUCCESS).
    applied     BOOLEAN       NOT NULL DEFAULT false,

    -- ADDED: only final statuses are valid in a callback.
    CONSTRAINT document_callbacks_status_check
        CHECK (status IN ('SUCCESS', 'FAILED'))
);

-- -----------------------------------------------------------------------------
-- Idempotency constraint (queries.sql #6)
-- callback_id is unique per Principal event, so it is unique globally (not
-- per document). Even if the Principal sent the same callback_id for another
-- document, it is the same event and must not be applied twice.
-- -----------------------------------------------------------------------------
CREATE UNIQUE INDEX IF NOT EXISTS ux_document_callbacks_callback_id
    ON document_callbacks (callback_id);

-- Callback history of a document (support screens, FK checks on delete).
CREATE INDEX IF NOT EXISTS ix_document_callbacks_document_id
    ON document_callbacks (document_id);

-- -----------------------------------------------------------------------------
-- Document indexes (queries.sql #8 explains the choices)
-- -----------------------------------------------------------------------------

-- Counts per status of one batch, list documents of a batch by status.
-- batch_id first: every query filters on one batch (equality); status second.
-- id last so "WHERE batch_id = $1 AND status = $2 ORDER BY id" needs no sort.
CREATE INDEX IF NOT EXISTS ix_documents_batch_status_id
    ON documents (batch_id, status, id);

-- Hot path for workers: claimable / retryable rows only. Small, because
-- most rows end up SUCCESS and leave the index.
CREATE INDEX IF NOT EXISTS ix_documents_actionable
    ON documents (batch_id, id)
    WHERE status IN ('PENDING', 'FAILED');

-- Lease recovery scans only PROCESSING rows ordered by lease age.
CREATE INDEX IF NOT EXISTS ix_documents_processing_locked_at
    ON documents (locked_at)
    WHERE status = 'PROCESSING';
