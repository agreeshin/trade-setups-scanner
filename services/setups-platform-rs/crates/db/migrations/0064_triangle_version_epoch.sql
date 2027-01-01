ALTER TABLE fixed_live_profiles ADD COLUMN triangle_epoch bigint NOT NULL DEFAULT 0;

-- Repair profiles switched before this migration without touching compatible cursors.
DELETE FROM triangle_fixed_profile_checkpoints c USING fixed_live_profiles p
WHERE c.profile_id = p.id AND c.algorithm_version <> p.algorithm_version;

CREATE FUNCTION reset_triangle_version() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.triangle_epoch := OLD.triangle_epoch + 1;
    DELETE FROM triangle_fixed_profile_checkpoints WHERE profile_id = OLD.id;
    DELETE FROM fixed_live_profile_status WHERE profile_id = OLD.id;
    RETURN NEW;
END $$;

CREATE TRIGGER reset_triangle_version BEFORE UPDATE OF algorithm_version ON fixed_live_profiles
FOR EACH ROW WHEN (OLD.algorithm_id IN ('triangles_bullish','triangles_bearish')
                   AND OLD.algorithm_version <> NEW.algorithm_version)
EXECUTE FUNCTION reset_triangle_version();
