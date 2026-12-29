-- One-time fresh-start reset.
-- Runs before workers start. Configuration, library files, staging and trash survive.
DROP TABLE sync_cutover_items;
DROP TABLE sync_cutover;
DROP SCHEMA sync_archive CASCADE;

TRUNCATE TABLE
    sync_work, sync_recorded_operations, sync_cursors,
    sync_inventory_readers, sync_inventory_versions, sync_files, sync_scans,
    operation_events, operation_items, operation_cancellations, operations, uploads,
    background_activity, file_hashes, watch_snapshot, watch_status, self_writes,
    scan_work, scan_schedule, folder_review_entries, folder_review_manifests
RESTART IDENTITY;

UPDATE trash SET operation_id=NULL;
UPDATE shares SET last_scan_at=NULL;
UPDATE peers SET cursor=0,received_cursor=0,events_applied=0,
    status='unknown',last_seen_at=NULL,last_error=NULL;
DELETE FROM settings WHERE starts_with(key,'inventory-verified:');
DELETE FROM audit WHERE split_part(action,'.',1) IN
    ('operation','upload','transfer','conflict','recovery');

-- Retain ownership of any paused Immich queue so the normal controller resumes it.
-- Discard only the deleted operations' holders and recovery obligations, not settings drift.
UPDATE immich_servers SET maintenance_json=(
    maintenance_json::jsonb || jsonb_build_object(
        'phase',CASE WHEN COALESCE((maintenance_json::jsonb->>'queue_paused_by_ism')::boolean,FALSE)
            THEN 'resuming' ELSE 'idle' END,
        'epoch',COALESCE((maintenance_json::jsonb->>'epoch')::bigint,0)+1,
        'active_ops',0,'unresolved_recoveries',0,'message',NULL
    )
)::text;
