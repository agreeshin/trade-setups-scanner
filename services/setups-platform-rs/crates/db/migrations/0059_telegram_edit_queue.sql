-- Follow-up "edit the already sent message" queue. The initial photo
-- placeholder is sent by telegram_delivery_outbox; this row owns the later
-- editMessageMedia call. It never creates a second Telegram message and never
-- extends the original TTL.
CREATE TABLE telegram_edit_outbox (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    setup_id integer NOT NULL REFERENCES live_setups(id) ON DELETE CASCADE,
    delivery_id text NOT NULL UNIQUE CHECK(length(delivery_id) BETWEEN 1 AND 128),
    original_delivery_id text NOT NULL CHECK(length(original_delivery_id) BETWEEN 1 AND 128),
    channel_id text NOT NULL CHECK(length(channel_id) BETWEEN 1 AND 128),
    message_id bigint NOT NULL CHECK(message_id>0),
    original_body_hash text NOT NULL CHECK(length(original_body_hash)=64),
    text text NOT NULL CHECK(octet_length(text)<=16384),
    entities jsonb NOT NULL CHECK(jsonb_typeof(entities)='array'),
    payload jsonb NOT NULL CHECK(octet_length(payload::text)<=32768),
    settings jsonb NOT NULL CHECK(octet_length(settings::text)<=4096),
    algorithm_id text NOT NULL,
    owner_id text NOT NULL,
    endpoint_url text NOT NULL CHECK(octet_length(endpoint_url)<=2048),
    slot_id bigint,
    generation_id bigint,
    config_revision bigint,
    fixed_config jsonb CHECK(octet_length(fixed_config::text)<=16384),
    raw_close_unix bigint NOT NULL,
    expires_at timestamptz NOT NULL,
    reserved_bytes bigint NOT NULL DEFAULT 0,
    attempts integer NOT NULL DEFAULT 0 CHECK(attempts BETWEEN 0 AND 5),
    not_before timestamptz NOT NULL DEFAULT now(),
    lease_owner text CHECK(length(lease_owner) BETWEEN 1 AND 200),
    lease_token bigint NOT NULL DEFAULT 0,
    lease_until timestamptz,
    last_error jsonb CHECK(octet_length(last_error::text)<=2048),
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX telegram_edit_due ON telegram_edit_outbox(not_before,id);
CREATE INDEX telegram_edit_expiry ON telegram_edit_outbox(expires_at);

-- Edit jobs share the same bounded Telegram budget as initial deliveries. A
-- full budget skips the edit (the already sent text remains) rather than
-- blocking live/API or growing an unbounded queue.
CREATE FUNCTION telegram_edit_account() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        PERFORM 1 FROM telegram_delivery_budget WHERE id=1 FOR UPDATE;
        IF NOT FOUND THEN RAISE EXCEPTION 'telegram_delivery_budget_missing'; END IF;
        IF NEW.expires_at<date_trunc('second',clock_timestamp()) THEN
            RETURN NULL;
        END IF;
        NEW.reserved_bytes:=32768;
        UPDATE telegram_delivery_budget SET pending_jobs=pending_jobs+1,pending_bytes=pending_bytes+NEW.reserved_bytes
          WHERE id=1 AND pending_jobs<max_jobs AND pending_bytes+NEW.reserved_bytes<=max_bytes;
        IF NOT FOUND THEN
            UPDATE telegram_delivery_budget SET capacity_skipped=capacity_skipped+1,last_capacity_skip_at=clock_timestamp() WHERE id=1;
            RETURN NULL;
        END IF;
        RETURN NEW;
    END IF;
    UPDATE telegram_delivery_budget SET pending_jobs=pending_jobs-1,pending_bytes=pending_bytes-OLD.reserved_bytes WHERE id=1;
    RETURN OLD;
END $$;
CREATE TRIGGER telegram_edit_insert_budget BEFORE INSERT ON telegram_edit_outbox
    FOR EACH ROW EXECUTE FUNCTION telegram_edit_account();
CREATE TRIGGER telegram_edit_delete_budget AFTER DELETE ON telegram_edit_outbox
    FOR EACH ROW EXECUTE FUNCTION telegram_edit_account();
