-- Dormant native-only controller metadata. No backfill or admission occurs.
ALTER TABLE adaptive_profiles ADD COLUMN native_activation jsonb;

CREATE FUNCTION adaptive_native_activation_valid_v1(value jsonb,algorithm text,revision bigint)
RETURNS boolean LANGUAGE sql IMMUTABLE STRICT AS $$
SELECT CASE
    WHEN algorithm<>'resistance_short' OR jsonb_typeof(value)<>'object'
        OR octet_length(value::text)>2048 THEN false
    WHEN NOT value ?& ARRAY['version','epochRevision','admissionCloseUnix','publicationFloorCloseUnix']
        OR value-ARRAY['version','epochRevision','admissionCloseUnix','publicationFloorCloseUnix']<>'{}'::jsonb THEN false
    WHEN (value->'version')::text<>'1'
        OR jsonb_typeof(value->'epochRevision') IS DISTINCT FROM 'number'
        OR jsonb_typeof(value->'admissionCloseUnix') IS DISTINCT FROM 'number'
        OR jsonb_typeof(value->'publicationFloorCloseUnix') IS DISTINCT FROM 'number' THEN false
    WHEN (value->'epochRevision')::text !~ '^(0|[1-9][0-9]{0,18})$'
        OR (value->'admissionCloseUnix')::text !~ '^(0|[1-9][0-9]{0,18})$'
        OR (value->'publicationFloorCloseUnix')::text !~ '^(0|[1-9][0-9]{0,18})$' THEN false
    ELSE (value->>'epochRevision')::numeric BETWEEN 1 AND revision::numeric
        AND (value->>'admissionCloseUnix')::numeric BETWEEN 0 AND 9223372036854775807::numeric
        AND (value->>'publicationFloorCloseUnix')::numeric BETWEEN (value->>'admissionCloseUnix')::numeric AND 9223372036854775807::numeric
        AND mod((value->>'admissionCloseUnix')::numeric,60)=0
        AND mod((value->>'publicationFloorCloseUnix')::numeric,60)=0
END
$$;

ALTER TABLE adaptive_profiles ADD CONSTRAINT adaptive_profiles_native_activation_v1
CHECK(native_activation IS NULL OR adaptive_native_activation_valid_v1(native_activation,algorithm_id,control_revision));
