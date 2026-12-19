CREATE TABLE telegram_registry (
    owner_id text PRIMARY KEY, channels jsonb NOT NULL DEFAULT '[]' CHECK(jsonb_array_length(channels)<=128),
    migrate_default boolean NOT NULL DEFAULT false
);
-- Consume this marker on the first successful registry sync, even if empty.
INSERT INTO telegram_registry(owner_id,migrate_default)
    SELECT 'admin',endpoint_url<>'' FROM telegram_relay_config WHERE id=1;
CREATE TABLE telegram_routes (
    owner_id text NOT NULL, algorithm_id text NOT NULL, channel_ids text[] NOT NULL CHECK(cardinality(channel_ids)<=128),
    mode text NOT NULL CHECK(mode IN ('confirmed','immediate')), PRIMARY KEY(owner_id,algorithm_id)
);
CREATE TABLE telegram_outcomes (
    setup_id integer NOT NULL REFERENCES live_setups(id) ON DELETE CASCADE,
    owner_id text NOT NULL, channel_id text NOT NULL, name text NOT NULL,
    delivery_id text NOT NULL UNIQUE, expires_at timestamptz NOT NULL,
    status text NOT NULL, attempts integer NOT NULL DEFAULT 0, error jsonb,
    PRIMARY KEY(setup_id,channel_id)
);
CREATE TABLE telegram_confirmation (
    setup_id integer PRIMARY KEY REFERENCES live_setups(id) ON DELETE CASCADE,
    target bigint NOT NULL, confirmed boolean NOT NULL DEFAULT false, needs_price boolean NOT NULL
);
ALTER TABLE telegram_delivery_outbox DROP CONSTRAINT telegram_delivery_outbox_setup_id_key,
    ADD COLUMN channel_id text, ADD COLUMN cancelled boolean NOT NULL DEFAULT false,
    ADD COLUMN sending boolean NOT NULL DEFAULT false,
    ADD UNIQUE NULLS NOT DISTINCT(setup_id,channel_id);
ALTER TABLE telegram_delivery_outbox DROP CONSTRAINT telegram_delivery_outbox_wire_version_check,
    ADD CHECK(wire_version IN (1,2,3) AND (wire_version=3)=(channel_id IS NOT NULL));

-- Existing feed clients only understand the legacy summary vocabulary. A
-- mixed final result is never 'sent'; per-channel details survive queue GC.
CREATE FUNCTION telegram_summary(p integer) RETURNS void LANGUAGE sql AS $$
    UPDATE live_setups SET telegram_delivery_updated_at=clock_timestamp(),telegram_delivery_status=(
        SELECT CASE WHEN bool_or(status IN ('pending','waiting')) THEN 'pending'
                    WHEN bool_and(status='sent') THEN 'sent'
                    WHEN bool_and(status='cancelled') THEN 'disabled'
                    WHEN bool_and(status='skipped_capacity') THEN 'skipped_capacity'
                    WHEN bool_and(status IN ('expired','missing_data')) THEN 'expired'
                    ELSE 'failed' END FROM telegram_outcomes WHERE setup_id=p)
    WHERE id=p AND EXISTS(SELECT FROM telegram_outcomes WHERE setup_id=p);
$$;
CREATE FUNCTION telegram_retire() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE telegram_outcomes SET attempts=OLD.attempts,
      status=CASE WHEN OLD.cancelled THEN 'cancelled'
        WHEN OLD.expires_at<date_trunc('second',clock_timestamp()) THEN
          CASE WHEN EXISTS(SELECT FROM telegram_confirmation WHERE setup_id=OLD.setup_id AND needs_price AND NOT confirmed)
            THEN 'missing_data' ELSE 'expired' END
        WHEN OLD.attempts>=5 THEN 'failed' ELSE 'cancelled' END,
      error=OLD.last_error WHERE setup_id=OLD.setup_id AND channel_id=OLD.channel_id AND status IN ('waiting','pending');
    IF NOT EXISTS(SELECT FROM telegram_delivery_outbox WHERE setup_id=OLD.setup_id) THEN
        DELETE FROM telegram_confirmation WHERE setup_id=OLD.setup_id;
    END IF;
    PERFORM telegram_summary(OLD.setup_id);
    RETURN OLD;
END $$;
CREATE TRIGGER telegram_retire AFTER DELETE ON telegram_delivery_outbox FOR EACH ROW
    WHEN (OLD.channel_id IS NOT NULL) EXECUTE FUNCTION telegram_retire();
