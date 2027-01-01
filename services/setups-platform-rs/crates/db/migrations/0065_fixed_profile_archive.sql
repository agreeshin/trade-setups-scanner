-- Keep the FK target of published setups, without admitting it to live again.
ALTER TABLE fixed_live_profiles ADD COLUMN archived_at timestamptz,
    ADD CONSTRAINT fixed_archive_stopped CHECK (archived_at IS NULL OR (delete_requested AND NOT enabled));
CREATE INDEX fixed_pending_archive ON fixed_live_profiles(owner_id,id)
    WHERE delete_requested AND NOT enabled AND archived_at IS NULL;
