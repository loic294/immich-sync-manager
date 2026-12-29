-- Forget obsolete Immich credentials. ISM's own state database is unchanged.
ALTER TABLE immich_servers
    DROP COLUMN database_url_enc,
    DROP COLUMN direct_writes_enabled,
    DROP COLUMN external_library_move_mode;

-- Old compatibility results described a database schema rather than API availability.
UPDATE immich_servers SET compatible = FALSE,
    external_library_api_capable = NULL,
    compatibility_detail = 'API-only upgrade: run the compatibility check in Servers';
