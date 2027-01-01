-- Manual study profiles reuse the adaptive live runtime through a synthetic
-- slot/generation. Research scheduling, cleanup and history must exclude them.
ALTER TABLE continuous_slots
    ADD COLUMN kind text NOT NULL DEFAULT 'research'
        CHECK (kind IN ('research', 'manual_profile'));
ALTER TABLE continuous_slots
    DROP CONSTRAINT continuous_slots_owner_id_algorithm_id_min_setups_per_day_key;
CREATE UNIQUE INDEX continuous_slots_research_unique
    ON continuous_slots (owner_id, algorithm_id, min_setups_per_day)
    WHERE kind = 'research';
ALTER TABLE continuous_slots
    DROP CONSTRAINT continuous_slots_owner_id_algorithm_id_fkey;

ALTER TABLE continuous_generations
    ADD COLUMN kind text NOT NULL DEFAULT 'research'
        CHECK (kind IN ('research', 'manual_profile'));
ALTER TABLE continuous_generations
    DROP CONSTRAINT continuous_generations_owner_id_algorithm_id_fkey;
CREATE INDEX continuous_generations_owner_kind
    ON continuous_generations (owner_id, kind);

ALTER TABLE adaptive_profiles
    ADD COLUMN kind text NOT NULL DEFAULT 'adaptive'
        CHECK (kind IN ('adaptive', 'manual')),
    ADD COLUMN source_study_id bigint REFERENCES optimization_studies(id) ON DELETE RESTRICT,
    ADD COLUMN delete_requested boolean NOT NULL DEFAULT false,
    ADD COLUMN deleted_at timestamptz;
ALTER TABLE adaptive_profiles
    DROP CONSTRAINT adaptive_profiles_owner_id_algorithm_id_min_setups_per_day_key;
CREATE UNIQUE INDEX adaptive_profiles_adaptive_unique
    ON adaptive_profiles (owner_id, algorithm_id, min_setups_per_day)
    WHERE kind = 'adaptive' AND deleted_at IS NULL;
CREATE UNIQUE INDEX adaptive_profiles_manual_source_unique
    ON adaptive_profiles (owner_id, source_study_id)
    WHERE kind = 'manual' AND source_study_id IS NOT NULL AND deleted_at IS NULL;
CREATE INDEX adaptive_profiles_owner_kind
    ON adaptive_profiles (owner_id, kind, deleted_at);

-- Deleted manual profiles stop participating in live control immediately.
CREATE OR REPLACE VIEW adaptive_live_controls AS
SELECT p.id, p.owner_id, p.algorithm_id,
       p.desired_running AND p.deleted_at IS NULL AS desired_running,
       p.control_revision AS config_revision,
       p.accepted_generation_id,
       CASE WHEN p.desired_running AND p.deleted_at IS NULL THEN 'running' ELSE 'stopped' END AS status,
       jsonb_build_object('adaptiveEnabled', a.enabled) AS config,
       p.source_study_id
FROM adaptive_profiles p
JOIN adaptive_live_permissions a USING (owner_id, algorithm_id);

-- One row per constant-parameter live profile. The duplicate guard is a
-- database invariant, not a browser-only check.
CREATE TABLE fixed_live_profiles (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    owner_id text NOT NULL CHECK (length(owner_id) BETWEEN 1 AND 120),
    algorithm_id text NOT NULL CHECK (length(algorithm_id) BETWEEN 1 AND 120),
    label text CHECK (label IS NULL OR length(label) BETWEEN 1 AND 120),
    algorithm_version text NOT NULL CONSTRAINT fixed_live_profiles_algorithm_version_check CHECK (
        CASE algorithm_id
            WHEN 'price_volume_spike' THEN algorithm_version = '1.1.1'
            WHEN 'price_drop_volume_spike' THEN algorithm_version = '1.1.1'
            WHEN 'resistance_short' THEN algorithm_version = '1.0.0'
            ELSE algorithm_version IN ('1', '2')
        END
    ),
    params jsonb NOT NULL CHECK (jsonb_typeof(params) = 'object' AND octet_length(params::text) <= 262144),
    fixed_analytics jsonb CHECK (fixed_analytics IS NULL OR jsonb_typeof(fixed_analytics) = 'object' AND octet_length(fixed_analytics::text) <= 4096),
    enabled boolean NOT NULL DEFAULT false,
    delete_requested boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX fixed_live_profiles_owner_algorithm
    ON fixed_live_profiles (owner_id, algorithm_id, id);
CREATE UNIQUE INDEX fixed_live_profiles_duplicate_unique
    ON fixed_live_profiles (owner_id, algorithm_id, algorithm_version, params, COALESCE(fixed_analytics, 'null'::jsonb))
    WHERE delete_requested = false;

CREATE TABLE fixed_live_profile_status (
    profile_id bigint PRIMARY KEY REFERENCES fixed_live_profiles(id) ON DELETE CASCADE,
    state text NOT NULL CHECK (state IN ('stopped', 'warming', 'partial', 'ready', 'error', 'waiting')),
    ready integer NOT NULL DEFAULT 0 CHECK (ready >= 0),
    total integer NOT NULL DEFAULT 0 CHECK (total >= 0),
    waiting integer NOT NULL DEFAULT 0 CHECK (waiting >= 0),
    errors integer NOT NULL DEFAULT 0 CHECK (errors >= 0),
    detail jsonb CHECK (detail IS NULL OR octet_length(detail::text) <= 8192),
    last_scan_at timestamptz,
    updated_at timestamptz NOT NULL DEFAULT now()
);

-- Fixed profiles need their own setup identity; otherwise two profiles of one
-- algorithm/version would collide on the same minute and one setup is lost.
ALTER TABLE live_setups
    ADD COLUMN fixed_profile_id bigint REFERENCES fixed_live_profiles(id) ON DELETE SET NULL;
DROP INDEX live_setups_identity_unique;
CREATE UNIQUE INDEX live_setups_identity_unique
    ON live_setups (exchange_code, category, symbol, algorithm_id, algorithm_version, open_time)
    WHERE adaptive_slot_id IS NULL AND fixed_profile_id IS NULL
      AND algorithm_id NOT IN ('triangles_bullish', 'triangles_bearish');
CREATE UNIQUE INDEX live_setups_fixed_profile_identity_unique
    ON live_setups (exchange_code, category, symbol, algorithm_id, algorithm_version, open_time, fixed_profile_id)
    WHERE adaptive_slot_id IS NULL AND fixed_profile_id IS NOT NULL
      AND algorithm_id NOT IN ('triangles_bullish', 'triangles_bearish');
DROP INDEX live_setups_triangle_identity_unique;
CREATE UNIQUE INDEX live_setups_triangle_identity_unique
    ON live_setups (exchange_code, category, symbol, algorithm_id, algorithm_version, open_time,
                    COALESCE(details #>> '{figure,id}', ''))
    WHERE adaptive_slot_id IS NULL AND fixed_profile_id IS NULL
      AND algorithm_id IN ('triangles_bullish', 'triangles_bearish');
CREATE UNIQUE INDEX live_setups_triangle_fixed_profile_identity_unique
    ON live_setups (exchange_code, category, symbol, algorithm_id, algorithm_version, open_time,
                    fixed_profile_id, COALESCE(details #>> '{figure,id}', ''))
    WHERE adaptive_slot_id IS NULL AND fixed_profile_id IS NOT NULL
      AND algorithm_id IN ('triangles_bullish', 'triangles_bearish');

-- New profiles use their own checkpoint table. The legacy table remains for
-- pre-profile history and for the legacy settings-based path.
CREATE TABLE triangle_fixed_profile_checkpoints (
    profile_id bigint NOT NULL REFERENCES fixed_live_profiles(id) ON DELETE CASCADE,
    algorithm_id text NOT NULL CHECK (algorithm_id IN ('triangles_bullish', 'triangles_bearish')),
    algorithm_version text NOT NULL CHECK (algorithm_version IN ('1', '2')),
    venue text NOT NULL CHECK (octet_length(venue) BETWEEN 1 AND 128),
    instrument text NOT NULL CHECK (octet_length(instrument) BETWEEN 1 AND 128),
    generation bigint NOT NULL CHECK (generation > 0),
    next_open bigint NOT NULL CHECK (next_open % 60 = 0),
    checkpoint bytea NOT NULL CHECK (octet_length(checkpoint) BETWEEN 45 AND 33554476),
    emit_from_open bigint CHECK (emit_from_open % 60 = 0),
    PRIMARY KEY (profile_id, venue, instrument)
);
CREATE INDEX triangle_fixed_profile_checkpoints_algorithm
    ON triangle_fixed_profile_checkpoints (algorithm_id, algorithm_version, profile_id);

DO $$
DECLARE
    v_profile_id bigint;
    v_algorithm text;
    v_version text;
    v_params jsonb;
    v_analytics jsonb;
    v_enabled boolean;
    v_label text;
    v_number integer;
BEGIN
    -- Legacy numeric scans used registry versions and only explicit false
    -- stopped a configured scan. Never synthesize a missing settings row.
    FOR v_algorithm, v_version, v_params, v_analytics, v_enabled IN
        SELECT split_part(key, ':', 2),
               CASE WHEN key IN ('algorithm:price_volume_spike', 'algorithm:price_drop_volume_spike') THEN '1.1.1'
                    WHEN key = 'algorithm:resistance_short' THEN '1.0.0'
                    ELSE coalesce(value->>'algorithmVersion', '1') END,
               coalesce(nullif(value->'params', 'null'), '{}'),
               nullif(value->'fixedAnalytics', 'null'),
               CASE WHEN key IN ('algorithm:price_volume_spike', 'algorithm:price_drop_volume_spike')
                    THEN coalesce(value->'enabled' = 'true', true)
                    ELSE coalesce(value->'enabled' = 'true', false) END
        FROM settings
        WHERE (key IN ('algorithm:triangles_bullish', 'algorithm:triangles_bearish', 'algorithm:resistance_short')
               AND jsonb_typeof(value->'params') = 'object')
           OR (key IN ('algorithm:price_volume_spike', 'algorithm:price_drop_volume_spike')
               AND (value ? 'enabled' OR jsonb_typeof(value->'params') = 'object')
               AND coalesce(jsonb_typeof(value->'params'), 'null') IN ('object', 'null'))
        ORDER BY (split_part(key, ':', 2) <> 'triangles_bullish'), split_part(key, ':', 2)
    LOOP
        SELECT count(*) + 1 INTO v_number FROM fixed_live_profiles WHERE algorithm_id = v_algorithm;
        v_label := format('Профиль %s', v_number);
        INSERT INTO fixed_live_profiles(owner_id, algorithm_id, label, algorithm_version, params, fixed_analytics, enabled)
        VALUES ('admin', v_algorithm, v_label, v_version, v_params, v_analytics, v_enabled)
        ON CONFLICT DO NOTHING
        RETURNING id INTO v_profile_id;
        IF v_profile_id IS NULL THEN
            SELECT id INTO v_profile_id FROM fixed_live_profiles
            WHERE owner_id = 'admin' AND algorithm_id = v_algorithm AND algorithm_version = v_version
              AND params = v_params AND COALESCE(fixed_analytics, 'null'::jsonb) = COALESCE(v_analytics, 'null'::jsonb)
              AND delete_requested = false
            ORDER BY id LIMIT 1;
        END IF;
        IF v_algorithm IN ('triangles_bullish', 'triangles_bearish') THEN
            INSERT INTO triangle_fixed_profile_checkpoints(profile_id,algorithm_id,algorithm_version,venue,instrument,generation,next_open,checkpoint,emit_from_open)
            SELECT v_profile_id,c.algorithm_id,c.algorithm_version,c.venue,c.instrument,c.generation,c.next_open,c.checkpoint,c.emit_from_open
            FROM triangle_fixed_checkpoints c
            WHERE c.algorithm_id=v_algorithm AND c.algorithm_version=v_version
            ON CONFLICT (profile_id,venue,instrument) DO NOTHING;
        END IF;
    END LOOP;
END $$;
