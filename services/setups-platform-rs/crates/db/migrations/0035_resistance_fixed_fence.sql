-- Installation-wide fixed resistance intent. Existing settings JSON/wire and
-- legacy algorithms are unchanged; no worker or delivery is admitted here.
CREATE TABLE resistance_fixed_control (
    id smallint PRIMARY KEY CHECK(id=1),
    generation bigint NOT NULL CHECK(generation>0),
    global_enabled boolean NOT NULL,
    algorithm_enabled boolean NOT NULL,
    list_configured boolean NOT NULL,
    params_setting jsonb NOT NULL CHECK(octet_length(params_setting::text)<=16384)
);
INSERT INTO resistance_fixed_control
SELECT 1,1,
    coalesce((SELECT value->'enabled'='true'::jsonb FROM settings WHERE key='live'),false),
    coalesce((SELECT value->'enabled'<>'false'::jsonb FROM settings WHERE key='algorithm:resistance_short'),true),
    coalesce((SELECT value->'configured'='true'::jsonb FROM settings WHERE key='instrument-list:live'),false),
    coalesce((SELECT value->'params' FROM settings WHERE key='algorithm:resistance_short'),'{}'::jsonb);

CREATE TABLE resistance_fixed_sources (
    instrument_key text PRIMARY KEY CHECK(octet_length(instrument_key) BETWEEN 1 AND 400),
    generation bigint NOT NULL CHECK(generation>0),
    source_identity jsonb NOT NULL CHECK(jsonb_typeof(source_identity)='object' AND octet_length(source_identity::text)<=4096),
    source_hash text NOT NULL CHECK(source_hash ~ '^[0-9a-f]{64}$')
);

CREATE FUNCTION resistance_fixed_counter_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.generation<>OLD.generation+1 THEN
        RAISE EXCEPTION 'resistance fixed generation must advance once' USING ERRCODE='23514';
    END IF;
    IF TG_TABLE_NAME='resistance_fixed_sources' THEN
        IF NEW.instrument_key IS DISTINCT FROM OLD.instrument_key THEN
            RAISE EXCEPTION 'resistance fixed source key is immutable' USING ERRCODE='23514';
        END IF;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER resistance_fixed_control_guard BEFORE UPDATE ON resistance_fixed_control
    FOR EACH ROW EXECUTE FUNCTION resistance_fixed_counter_guard();
CREATE TRIGGER resistance_fixed_source_guard BEFORE UPDATE ON resistance_fixed_sources
    FOR EACH ROW EXECUTE FUNCTION resistance_fixed_counter_guard();

CREATE FUNCTION resistance_fixed_settings_changed() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    old_key text; new_key text; old_value jsonb; new_value jsonb;
    old_enabled boolean; new_enabled boolean; old_params jsonb; new_params jsonb;
BEGIN
    IF TG_OP<>'INSERT' THEN old_key:=OLD.key; old_value:=OLD.value; END IF;
    IF TG_OP<>'DELETE' THEN new_key:=NEW.key; new_value:=NEW.value; END IF;
    IF old_key='live' OR new_key='live' THEN
        old_enabled:=CASE WHEN old_key='live' THEN coalesce(old_value->'enabled'='true'::jsonb,false) ELSE false END;
        new_enabled:=CASE WHEN new_key='live' THEN coalesce(new_value->'enabled'='true'::jsonb,false) ELSE false END;
        IF old_enabled IS DISTINCT FROM new_enabled THEN
            UPDATE resistance_fixed_control SET generation=generation+1,global_enabled=new_enabled WHERE id=1;
        END IF;
    END IF;
    IF old_key='algorithm:resistance_short' OR new_key='algorithm:resistance_short' THEN
        old_enabled:=CASE WHEN old_key='algorithm:resistance_short' THEN coalesce(old_value->'enabled'<>'false'::jsonb,true) ELSE true END;
        new_enabled:=CASE WHEN new_key='algorithm:resistance_short' THEN coalesce(new_value->'enabled'<>'false'::jsonb,true) ELSE true END;
        old_params:=CASE WHEN old_key='algorithm:resistance_short' THEN coalesce(old_value->'params','{}'::jsonb) ELSE '{}'::jsonb END;
        new_params:=CASE WHEN new_key='algorithm:resistance_short' THEN coalesce(new_value->'params','{}'::jsonb) ELSE '{}'::jsonb END;
        IF ROW(old_enabled,old_params) IS DISTINCT FROM ROW(new_enabled,new_params) THEN
            UPDATE resistance_fixed_control SET generation=generation+1,
                algorithm_enabled=new_enabled,params_setting=new_params WHERE id=1;
        END IF;
    END IF;
    IF old_key='instrument-list:live' OR new_key='instrument-list:live' THEN
        old_enabled:=CASE WHEN old_key='instrument-list:live' THEN coalesce(old_value->'configured'='true'::jsonb,false) ELSE false END;
        new_enabled:=CASE WHEN new_key='instrument-list:live' THEN coalesce(new_value->'configured'='true'::jsonb,false) ELSE false END;
        IF old_enabled IS DISTINCT FROM new_enabled THEN
            UPDATE resistance_fixed_control SET generation=generation+1,list_configured=new_enabled WHERE id=1;
        END IF;
    END IF;
    RETURN NULL;
END $$;

-- Defer the fence update until writers have finished their settings/list row
-- work. Native readers lock only this projection, never those underlying rows.
-- NEW/OLD events (not final value equality) retain Stop/Start and A/B/A even
-- when both transitions occur inside one committed transaction.
CREATE CONSTRAINT TRIGGER resistance_fixed_settings_insert AFTER INSERT ON settings
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
    WHEN (NEW.key IN ('live','algorithm:resistance_short','instrument-list:live'))
    EXECUTE FUNCTION resistance_fixed_settings_changed();
CREATE CONSTRAINT TRIGGER resistance_fixed_settings_update AFTER UPDATE ON settings
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
    WHEN (OLD.key IN ('live','algorithm:resistance_short','instrument-list:live') OR
          NEW.key IN ('live','algorithm:resistance_short','instrument-list:live'))
    EXECUTE FUNCTION resistance_fixed_settings_changed();
CREATE CONSTRAINT TRIGGER resistance_fixed_settings_delete AFTER DELETE ON settings
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
    WHEN (OLD.key IN ('live','algorithm:resistance_short','instrument-list:live'))
    EXECUTE FUNCTION resistance_fixed_settings_changed();

CREATE FUNCTION resistance_fixed_selection_changed() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='UPDATE' AND ROW(OLD.list_type,OLD.exchange_code,OLD.category,OLD.symbol)
        IS NOT DISTINCT FROM ROW(NEW.list_type,NEW.exchange_code,NEW.category,NEW.symbol) THEN
        RETURN NULL;
    END IF;
    UPDATE resistance_fixed_control SET generation=generation+1 WHERE id=1;
    RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER resistance_fixed_list_insert AFTER INSERT ON instrument_lists
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.list_type='live')
    EXECUTE FUNCTION resistance_fixed_selection_changed();
CREATE CONSTRAINT TRIGGER resistance_fixed_list_update AFTER UPDATE ON instrument_lists
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (OLD.list_type='live' OR NEW.list_type='live')
    EXECUTE FUNCTION resistance_fixed_selection_changed();
CREATE CONSTRAINT TRIGGER resistance_fixed_list_delete AFTER DELETE ON instrument_lists
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (OLD.list_type='live')
    EXECUTE FUNCTION resistance_fixed_selection_changed();
