ALTER TABLE watch_settings ADD COLUMN subfolders_json TEXT NOT NULL DEFAULT '[]';
ALTER TABLE scan_schedule ADD COLUMN priority BOOLEAN NOT NULL DEFAULT FALSE;

CREATE TABLE mapping_sync_requests (
    root_id TEXT PRIMARY KEY REFERENCES mappings(root_id) ON DELETE CASCADE,
    generation BIGINT NOT NULL DEFAULT 1
);
