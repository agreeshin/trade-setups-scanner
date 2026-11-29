/* eslint-disable @typescript-eslint/no-explicit-any -- official Kysely migration signature. */
import { sql, type Kysely } from "kysely";

export async function up(db: Kysely<any>): Promise<void> {
  // Existing plans deliberately remain version 0: deployment is NOT a request
  // to populate their historical HTFs. Only a new ordinary plan opts into v1.
  await db.schema.alterTable("backfill_plans")
    .addColumn("workflow_version", "integer", (c) => c.notNull().defaultTo(0))
    .addColumn("idempotency_key", "text")
    .addColumn("request_hash", "text")
    .execute();
  await sql`CREATE UNIQUE INDEX backfill_plans_request_key ON backfill_plans(requested_by,idempotency_key)
    WHERE idempotency_key IS NOT NULL`.execute(db);
  await db.schema.alterTable("backfill_plan_items")
    .addColumn("raw_ready", "boolean", (c) => c.notNull().defaultTo(false))
    .addColumn("aggregation_job_id", "uuid")
    .addColumn("aggregation_status", "text", (c) => c.notNull().defaultTo("waiting_raw"))
    .addColumn("aggregation_error", "text")
    .execute();
  await sql`CREATE INDEX backfill_plan_items_aggregation_pending ON backfill_plan_items(updated_at,plan_id,instrument_id)
    WHERE aggregation_job_id IS NULL AND aggregation_status IN ('waiting_raw','pending','throttled')`.execute(db);
}

export async function down(db: Kysely<any>): Promise<void> {
  await db.schema.dropIndex("backfill_plan_items_aggregation_pending").execute();
  await db.schema.alterTable("backfill_plan_items").dropColumn("aggregation_error").dropColumn("aggregation_status")
    .dropColumn("aggregation_job_id").dropColumn("raw_ready").execute();
  await db.schema.dropIndex("backfill_plans_request_key").execute();
  await db.schema.alterTable("backfill_plans").dropColumn("request_hash").dropColumn("idempotency_key").dropColumn("workflow_version").execute();
}
