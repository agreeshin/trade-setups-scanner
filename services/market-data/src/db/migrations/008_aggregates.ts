/* eslint-disable @typescript-eslint/no-explicit-any -- migration schema view. */
import { sql, type Kysely } from "kysely";

export async function up(db: Kysely<any>): Promise<void> {
  await sql`CREATE SEQUENCE aggregation_generation_seq AS bigint`.execute(db);
  await sql`CREATE TABLE aggregation_targets (
    instrument_id integer NOT NULL REFERENCES instruments(id) ON DELETE CASCADE,
    timeframe text NOT NULL CHECK (timeframe IN ('2m','5m','10m','15m','30m','1h','2h','4h','1d','1w','1M')),
    enabled boolean NOT NULL DEFAULT false,
    revision bigint NOT NULL DEFAULT nextval('aggregation_generation_seq'),
    updated_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(instrument_id,timeframe)
  )`.execute(db);
  await sql`CREATE TABLE aggregation_jobs (
    id uuid PRIMARY KEY, instrument_id integer NOT NULL REFERENCES instruments(id) ON DELETE CASCADE,
    kind text NOT NULL CHECK (kind IN ('history','live','repair')),
    idempotency_key text UNIQUE, request_hash text NOT NULL,
    timeframes text[] NOT NULL, from_unix bigint NOT NULL, to_unix bigint NOT NULL,
    effective_from_unix bigint NOT NULL, effective_to_unix bigint NOT NULL,
    cursor_unix bigint NOT NULL, checkpoint jsonb NOT NULL DEFAULT '{"version":1,"accumulators":{}}',
    status text NOT NULL DEFAULT 'queued' CHECK (status IN ('queued','running','done','cancelled','failed')),
    lease_token uuid, lease_until timestamptz, not_before timestamptz NOT NULL DEFAULT now(),
    error text, source_epoch uuid NOT NULL, source_generation bigint,
    created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
    CHECK (from_unix < to_unix AND effective_from_unix <= from_unix AND effective_to_unix >= to_unix)
  )`.execute(db);
  await sql`CREATE INDEX aggregation_jobs_admission ON aggregation_jobs(status,kind,not_before)`.execute(db);
  await sql`CREATE UNIQUE INDEX aggregation_one_live ON aggregation_jobs(instrument_id) WHERE kind='live' AND status IN ('queued','running')`.execute(db);
  await sql`CREATE UNIQUE INDEX aggregation_one_repair ON aggregation_jobs(instrument_id) WHERE kind='repair' AND status IN ('queued','running')`.execute(db);
  // Fences exist only for active bounded work, not for every historical day.
  // A never-reused sequence supplies both identity and mutation generations.
  await sql`CREATE TABLE aggregation_fences (
    job_id uuid PRIMARY KEY REFERENCES aggregation_jobs(id) ON DELETE CASCADE,
    instrument_id integer NOT NULL REFERENCES instruments(id) ON DELETE CASCADE,
    from_unix bigint NOT NULL, to_unix bigint NOT NULL,
    generation bigint NOT NULL DEFAULT nextval('aggregation_generation_seq'),
    CHECK (from_unix <= to_unix)
  )`.execute(db);
  await sql`CREATE INDEX aggregation_fences_instrument ON aggregation_fences(instrument_id)`.execute(db);
  // One bounded multirange per instrument; fragmentation coalesces losslessly.
  // Consumed prefixes are subtracted transactionally by the worker.
  await sql`CREATE TABLE aggregation_dirty (
    instrument_id integer PRIMARY KEY REFERENCES instruments(id) ON DELETE CASCADE,
    spans int8multirange NOT NULL, generation bigint NOT NULL DEFAULT nextval('aggregation_generation_seq'),
    updated_at timestamptz NOT NULL DEFAULT now(), CHECK (octet_length(spans::text) <= 16384)
  )`.execute(db);
  await sql`CREATE TABLE aggregated_candles (
    instrument_id integer NOT NULL REFERENCES instruments(id) ON DELETE CASCADE,
    timeframe text NOT NULL, open_time_unix bigint NOT NULL, end_time_unix bigint NOT NULL,
    open numeric, high numeric, low numeric, close numeric, volume numeric, quote_turnover numeric,
    real_minutes integer NOT NULL, expected_minutes integer NOT NULL,
    data_through_unix bigint, max_minute_unix bigint,
    quality jsonb NOT NULL, provenance jsonb NOT NULL,
    computed_at timestamptz NOT NULL DEFAULT now(), revision bigint NOT NULL DEFAULT nextval('aggregation_generation_seq'),
    PRIMARY KEY(instrument_id,timeframe,open_time_unix), CHECK(open_time_unix < end_time_unix)
  )`.execute(db);
  await sql`CREATE TABLE aggregation_heads (LIKE aggregated_candles INCLUDING DEFAULTS INCLUDING CONSTRAINTS)`.execute(db);
  await sql`ALTER TABLE aggregation_heads ADD PRIMARY KEY(instrument_id,timeframe),
    ADD FOREIGN KEY(instrument_id) REFERENCES instruments(id) ON DELETE CASCADE`.execute(db);
  await sql`CREATE FUNCTION mark_aggregation_dirty(inst integer, lo bigint, hi bigint) RETURNS void LANGUAGE plpgsql AS $$
    DECLARE merged int8multirange;
    BEGIN
      IF lo >= hi THEN RETURN; END IF;
      -- Registration takes the same short lock before creating/extending a
      -- fence. A source transaction that saw no fence must COMMIT first;
      -- transactions arriving later see the committed fence in this trigger.
      IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'aggregation source mutations require READ COMMITTED isolation';
      END IF;
      PERFORM pg_advisory_xact_lock_shared(716243922,inst);
      -- Same lock order as publication: fences by job ID, then dirty row.
      PERFORM job_id FROM aggregation_fences WHERE instrument_id=inst AND from_unix < hi AND to_unix > lo ORDER BY job_id FOR UPDATE;
      UPDATE aggregation_fences SET generation=nextval('aggregation_generation_seq')
        WHERE instrument_id=inst AND from_unix < hi AND to_unix > lo;
      IF NOT EXISTS(SELECT 1 FROM aggregation_targets WHERE instrument_id=inst)
        AND NOT EXISTS(SELECT 1 FROM aggregation_jobs WHERE instrument_id=inst AND status IN ('queued','running')) THEN RETURN; END IF;
      INSERT INTO aggregation_dirty(instrument_id,spans) VALUES(inst,int8multirange(int8range(lo,hi,'[)')))
        ON CONFLICT(instrument_id) DO UPDATE SET spans=aggregation_dirty.spans + EXCLUDED.spans,
          generation=nextval('aggregation_generation_seq'),updated_at=now()
        RETURNING spans INTO merged;
      IF (SELECT count(*) FROM unnest(merged)) > 64 THEN
        UPDATE aggregation_dirty SET spans=int8multirange(range_merge(merged)) WHERE instrument_id=inst;
      END IF;
    END
  $$`.execute(db);
  // Transition relation contains ONLY actually inserted canonical rows. No
  // changes to the existing writer, revisions, conflicts or read guards.
  await sql`CREATE FUNCTION aggregation_raw_inserted() RETURNS trigger LANGUAGE plpgsql AS $$
    DECLARE r record;
    BEGIN
      FOR r IN SELECT instrument_id, min(extract(epoch FROM open_time)::bigint) lo,
        max(extract(epoch FROM open_time)::bigint)+60 hi FROM aggregation_inserted GROUP BY instrument_id ORDER BY instrument_id
      LOOP PERFORM mark_aggregation_dirty(r.instrument_id,r.lo,r.hi); END LOOP;
      RETURN NULL;
    END
  $$`.execute(db);
  await sql`CREATE TRIGGER aggregation_canonical_insert AFTER INSERT ON candles
    REFERENCING NEW TABLE AS aggregation_inserted FOR EACH STATEMENT EXECUTE FUNCTION aggregation_raw_inserted()`.execute(db);
  await sql`CREATE FUNCTION aggregation_quality_changed() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
      IF TG_TABLE_NAME='instruments' THEN
        IF (OLD.listed_at,OLD.delisted_at,OLD.status) IS DISTINCT FROM (NEW.listed_at,NEW.delisted_at,NEW.status) THEN
          PERFORM mark_aggregation_dirty(NEW.id,0,4102444800);
        END IF;
      ELSE
        IF TG_OP <> 'INSERT' THEN PERFORM mark_aggregation_dirty(OLD.instrument_id,extract(epoch FROM OLD.from_ts)::bigint,extract(epoch FROM OLD.to_ts)::bigint+60); END IF;
        IF TG_OP <> 'DELETE' THEN PERFORM mark_aggregation_dirty(NEW.instrument_id,extract(epoch FROM NEW.from_ts)::bigint,extract(epoch FROM NEW.to_ts)::bigint+60); END IF;
      END IF;
      RETURN NULL;
    END
  $$`.execute(db);
  await sql`CREATE TRIGGER aggregation_lifecycle AFTER UPDATE ON instruments FOR EACH ROW EXECUTE FUNCTION aggregation_quality_changed()`.execute(db);
  await sql`CREATE TRIGGER aggregation_verification AFTER INSERT OR UPDATE OR DELETE ON gap_verifications FOR EACH ROW EXECUTE FUNCTION aggregation_quality_changed()`.execute(db);
}

export async function down(db: Kysely<any>): Promise<void> {
  await sql`DROP TRIGGER aggregation_verification ON gap_verifications`.execute(db);
  await sql`DROP TRIGGER aggregation_lifecycle ON instruments`.execute(db);
  await sql`DROP TRIGGER aggregation_canonical_insert ON candles`.execute(db);
  await sql`DROP FUNCTION aggregation_quality_changed(), aggregation_raw_inserted(), mark_aggregation_dirty(integer,bigint,bigint)`.execute(db);
  for (const name of ["aggregation_heads","aggregated_candles","aggregation_dirty","aggregation_fences","aggregation_jobs","aggregation_targets"])
    await sql`DROP TABLE ${sql.table(name)}`.execute(db);
  await sql`DROP SEQUENCE aggregation_generation_seq`.execute(db);
}
