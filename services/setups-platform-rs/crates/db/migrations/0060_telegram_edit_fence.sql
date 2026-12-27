ALTER TABLE telegram_delivery_outbox ADD COLUMN edit_settings jsonb
    CHECK (octet_length(edit_settings::text) <= 4096);
ALTER TABLE telegram_edit_outbox
    ADD COLUMN settings_revision bigint,
    ADD COLUMN request_body bytea CHECK (octet_length(request_body) BETWEEN 1 AND 393216);

-- Old jobs have no provable revision. Leave their original messages intact.
CREATE VIEW telegram_allowed_edits AS
SELECT e.id FROM telegram_edit_outbox e
JOIN telegram_relay_config c ON c.id=1 AND c.enabled AND c.revision=e.settings_revision
    AND c.endpoint_url=e.endpoint_url
JOIN telegram_routes r ON r.owner_id=e.owner_id AND r.algorithm_id=e.algorithm_id
    AND e.channel_id=ANY(r.channel_ids);

CREATE FUNCTION telegram_edit_freeze() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.request_body IS NOT NULL AND NEW.request_body IS DISTINCT FROM OLD.request_body THEN
        RAISE EXCEPTION 'telegram_edit_frozen_body_immutable';
    END IF;
    IF OLD.request_body IS NULL AND NEW.request_body IS NOT NULL THEN
        UPDATE telegram_delivery_budget SET pending_bytes=pending_bytes+octet_length(NEW.request_body)
          WHERE id=1 AND pending_bytes+octet_length(NEW.request_body)<=max_bytes;
        IF NOT FOUND THEN RETURN NULL; END IF;
        NEW.reserved_bytes:=OLD.reserved_bytes+octet_length(NEW.request_body);
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER telegram_edit_freeze_body BEFORE UPDATE OF request_body ON telegram_edit_outbox
    FOR EACH ROW EXECUTE FUNCTION telegram_edit_freeze();
