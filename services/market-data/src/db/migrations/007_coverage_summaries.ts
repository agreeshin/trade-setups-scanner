/* eslint-disable @typescript-eslint/no-explicit-any -- Kysely migration schema view. */
import { sql, type Kysely } from "kysely";

export async function up(db: Kysely<any>): Promise<void> {
  // Catalogue only: legacy candle/verification history is built by bounded,
  // resumable background pages, never by the migration or an HTTP request.
  await sql`CREATE TABLE coverage_summaries (
    instrument_id integer PRIMARY KEY REFERENCES instruments(id) ON DELETE CASCADE,
    first_minute timestamptz, last_minute timestamptz,
    total_candles bigint, verified_minutes bigint,
    source_revision bigint, updated_at timestamptz,
    build_revision bigint,
    build_complete boolean NOT NULL DEFAULT false,
    candle_cursor timestamptz, verification_cursor bigint NOT NULL DEFAULT 0,
    build_total bigint NOT NULL DEFAULT 0,
    build_first timestamptz, build_last timestamptz,
    build_verified bigint NOT NULL DEFAULT 0,
    build_updated_at timestamptz NOT NULL DEFAULT statement_timestamp()
  )`.execute(db);
  await sql`INSERT INTO coverage_summaries (instrument_id) SELECT id FROM instruments`.execute(db);
  await sql`CREATE INDEX coverage_summary_build_queue ON coverage_summaries (build_updated_at, instrument_id)
    WHERE NOT build_complete`.execute(db);
  await sql`CREATE INDEX gap_verification_summary_cursor ON gap_verifications (instrument_id, id)`.execute(db);
  await sql`CREATE FUNCTION initialize_coverage_summary() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
      INSERT INTO coverage_summaries (instrument_id, total_candles, verified_minutes, source_revision, build_revision, updated_at, build_complete)
        VALUES (NEW.id, 0, 0, 0, 0, statement_timestamp(), true);
      RETURN NEW;
    END
  $$`.execute(db);
  await sql`CREATE TRIGGER instrument_coverage_summary AFTER INSERT ON instruments
    FOR EACH ROW EXECUTE FUNCTION initialize_coverage_summary()`.execute(db);
  // Verification writes (including direct SQL and deletes) serialize on the
  // same summary row held by the builder. Sequence IDs allocated before a lock
  // wait are handled by the <= cursor rule, not assumed to commit in ID order.
  await sql`CREATE FUNCTION update_verified_summary() RETURNS trigger LANGUAGE plpgsql AS $$
    DECLARE iid integer; delta bigint; counted boolean; old_minutes bigint := 0; new_minutes bigint := 0;
    BEGIN
      IF TG_OP = 'UPDATE' AND (NEW.id <> OLD.id OR NEW.instrument_id <> OLD.instrument_id) THEN
        RAISE EXCEPTION 'verification identity is immutable';
      END IF;
      IF TG_OP = 'DELETE' THEN iid := OLD.instrument_id; ELSE iid := NEW.instrument_id; END IF;
      PERFORM 1 FROM coverage_summaries WHERE instrument_id = iid FOR UPDATE;
      IF TG_OP <> 'INSERT' AND OLD.kind = 'no_trade' THEN
        SELECT build_complete OR OLD.id <= verification_cursor INTO counted FROM coverage_summaries WHERE instrument_id = iid;
        IF counted THEN old_minutes := floor(extract(epoch FROM (OLD.to_ts - OLD.from_ts)) / 60) + 1; END IF;
      END IF;
      IF TG_OP <> 'DELETE' AND NEW.kind = 'no_trade' THEN
        SELECT build_complete OR NEW.id <= verification_cursor INTO counted FROM coverage_summaries WHERE instrument_id = iid;
        IF counted THEN new_minutes := floor(extract(epoch FROM (NEW.to_ts - NEW.from_ts)) / 60) + 1; END IF;
      END IF;
      delta := new_minutes - old_minutes;
      UPDATE coverage_summaries SET build_verified = build_verified + delta,
        verified_minutes = CASE WHEN build_complete THEN verified_minutes + delta ELSE verified_minutes END,
        updated_at = CASE WHEN build_complete THEN statement_timestamp() ELSE updated_at END
        WHERE instrument_id = iid;
      RETURN NULL;
    END
  $$`.execute(db);
  await sql`CREATE TRIGGER gap_verification_coverage_summary AFTER INSERT OR UPDATE OR DELETE ON gap_verifications
    FOR EACH ROW EXECUTE FUNCTION update_verified_summary()`.execute(db);
}

export async function down(db: Kysely<any>): Promise<void> {
  await sql`DROP TRIGGER gap_verification_coverage_summary ON gap_verifications`.execute(db);
  await sql`DROP FUNCTION update_verified_summary()`.execute(db);
  await sql`DROP TRIGGER instrument_coverage_summary ON instruments`.execute(db);
  await sql`DROP FUNCTION initialize_coverage_summary()`.execute(db);
  await sql`DROP INDEX gap_verification_summary_cursor`.execute(db);
  await db.schema.dropTable("coverage_summaries").execute();
}
