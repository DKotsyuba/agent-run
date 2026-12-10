-- Preserve exact layout bytes and operation ownership while widening the state check.
ALTER TABLE runtime_storage_layouts RENAME TO runtime_storage_layouts_v47;
DROP INDEX idx_runtime_storage_layouts_pending;

CREATE TABLE runtime_storage_layouts (
    runtime_home TEXT PRIMARY KEY
        CHECK (length(runtime_home) > 1 AND runtime_home LIKE '/%'),
    index_sha256 TEXT NOT NULL CHECK (length(index_sha256) = 64),
    layout_json TEXT NOT NULL
        CHECK (json_valid(layout_json) AND length(CAST(layout_json AS BLOB)) <= 65536),
    layout_sha256 TEXT NOT NULL CHECK (length(layout_sha256) = 64),
    state TEXT NOT NULL CHECK (state IN ('prepared','committed','maintaining')),
    operation_token TEXT NOT NULL CHECK (length(operation_token) BETWEEN 16 AND 64),
    owner_agent_id TEXT,
    updated_at REAL NOT NULL
);
CREATE INDEX idx_runtime_storage_layouts_pending
    ON runtime_storage_layouts(updated_at) WHERE state IN ('prepared','maintaining');

INSERT INTO runtime_storage_layouts
SELECT * FROM runtime_storage_layouts_v47;
DROP TABLE runtime_storage_layouts_v47;
