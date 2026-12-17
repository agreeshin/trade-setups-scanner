-- Keep the existing triggers and budget accounting. The notification deadline is inclusive.
CREATE OR REPLACE FUNCTION adaptive_notification_account() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        PERFORM 1 FROM adaptive_notification_budget WHERE id = 1 FOR UPDATE;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'notification_outbox_budget_missing';
        END IF;
        IF NEW.expires_at < clock_timestamp() THEN
            UPDATE live_setups SET notification_delivery_status = 'expired',
                notification_delivery_updated_at = clock_timestamp() WHERE id = NEW.setup_id;
            IF NOT FOUND THEN
                RAISE EXCEPTION 'notification_outbox_setup_missing' USING ERRCODE = '23503';
            END IF;
            RETURN NULL;
        END IF;
        UPDATE adaptive_notification_budget
           SET pending_jobs = pending_jobs + 1,
               pending_bytes = pending_bytes + octet_length(NEW.payload::text)
         WHERE id = 1 AND pending_jobs < max_jobs
           AND pending_bytes + octet_length(NEW.payload::text) <= max_bytes;
        IF NOT FOUND THEN
            UPDATE live_setups SET notification_delivery_status = 'skipped_capacity',
                notification_delivery_updated_at = clock_timestamp() WHERE id = NEW.setup_id;
            IF NOT FOUND THEN
                RAISE EXCEPTION 'notification_outbox_setup_missing' USING ERRCODE = '23503';
            END IF;
            UPDATE adaptive_notification_budget SET capacity_skipped = capacity_skipped + 1,
                last_capacity_skip_at = clock_timestamp() WHERE id = 1;
            RETURN NULL;
        END IF;
        UPDATE live_setups SET notification_delivery_status = 'pending',
            notification_delivery_updated_at = clock_timestamp() WHERE id = NEW.setup_id;
        RETURN NEW;
    END IF;
    UPDATE adaptive_notification_budget
       SET pending_jobs = pending_jobs - 1,
           pending_bytes = pending_bytes - octet_length(OLD.payload::text)
     WHERE id = 1;
    RETURN OLD;
END;
$$;
