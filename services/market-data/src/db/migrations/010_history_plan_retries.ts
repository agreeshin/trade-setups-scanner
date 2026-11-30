/* eslint-disable @typescript-eslint/no-explicit-any -- official Kysely migration signature. */
import { type Kysely } from "kysely";

export async function up(db: Kysely<any>): Promise<void> {
  // One accepted retry demand per parent; NULL leaves all existing plans intact.
  await db.schema.alterTable("backfill_plans")
    .addColumn("retry_of_plan_id", "integer", (column) => column.references("backfill_plans.id").unique())
    .execute();
}

export async function down(db: Kysely<any>): Promise<void> {
  await db.schema.alterTable("backfill_plans").dropColumn("retry_of_plan_id").execute();
}
