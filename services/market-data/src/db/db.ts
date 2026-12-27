import { Kysely, PostgresDialect, type LogEvent } from "kysely";
import { Pool } from "pg";
import type { MarketDataDB } from "./schema.js";

export function createDb(databaseUrl: string, options: { max?: number; statementTimeoutMs?: number; applicationName?: string; onQueryPressure?: () => void } = {}): Kysely<MarketDataDB> {
  return new Kysely<MarketDataDB>({
    ...(options.onQueryPressure ? { log: (event: LogEvent) => {
      if (event.level === "error" || event.queryDurationMillis >= 1000) options.onQueryPressure?.();
    } } : {}),
    dialect: new PostgresDialect({
      pool: new Pool({ connectionString: databaseUrl, max: options.max ?? 10,
        ...(options.statementTimeoutMs===undefined?{}:{statement_timeout:options.statementTimeoutMs,query_timeout:options.statementTimeoutMs+1000,
          // Allow a timed-out statement to roll back and return the sole pool connection.
          connectionTimeoutMillis:options.statementTimeoutMs+1000}),
        ...(options.applicationName===undefined?{}:{application_name:options.applicationName}) }),
    }),
  });
}
