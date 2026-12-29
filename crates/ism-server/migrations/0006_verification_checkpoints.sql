ALTER TABLE sync_files ADD COLUMN verification_json TEXT
    CHECK (verification_json IS NULL OR verification_json IS JSON OBJECT);
ALTER TABLE sync_work ADD COLUMN staging_verification_json TEXT
    CHECK (staging_verification_json IS NULL OR staging_verification_json IS JSON OBJECT);
