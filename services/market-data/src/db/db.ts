import { Kysely, PostgresDialect, type LogEvent } from "kysely";
import { Pool } from "pg";
import type { MarketDataDB } from "./schema.js";

export function createDb(databaseUrl: string, options: { max?: number; statementTimeoutMs?: number; applicationName?: string; onQueryPressure?: () => void; onConnectionError?: (error: Error) => void; prepareAggregationWrites?: boolean } = {}): Kysely<MarketDataDB> {
  const pool = new Pool({ connectionString: databaseUrl, max: options.max ?? 10,
    ...(options.statementTimeoutMs===undefined?{}:{statement_timeout:options.statementTimeoutMs,query_timeout:options.statementTimeoutMs+1000,
      // Allow a timed-out statement to roll back and return the sole pool connection.
      connectionTimeoutMillis:options.statementTimeoutMs+1000}),
    ...(options.applicationName===undefined?{}:{application_name:options.applicationName}) });
  const report = options.onConnectionError;
  if (report) {
    // pg-pool forwards idle errors, but detaches its listener while a client is checked out.
    pool.on("error", report);
    pool.on("acquire", client => client.on("error", report));
    pool.on("release", (_, client) => client.off("error", report));
  }
  if (options.prepareAggregationWrites) pool.on("connect", client => {
    // Two shapes per physical connection. Other page sizes stay unnamed.
    const forms = new Map<string, string>();
    client.query = new Proxy(client.query.bind(client), {
      apply(query, receiver: unknown, args: unknown[]): unknown {
        const [text, values] = args;
        if (args.length === 2 && typeof text === "string" && Array.isArray(values)) {
          const name = values.length === 11 * 16 + 2 && text.startsWith('insert into "aggregation_heads" ')
            ? "agg_heads_11" : values.length === 16 + 3 && text.startsWith('insert into "aggregated_candles" ')
              ? "agg_closed_1" : undefined;
          if (name && text.includes("on conflict")) {
            if (!forms.has(name)) forms.set(name, text);
            if (forms.get(name) === text) return Reflect.apply(query, receiver, [{ name, text, values }]);
          }
        }
        return Reflect.apply(query, receiver, args);
      },
    });
  });
  return new Kysely<MarketDataDB>({
    ...(options.onQueryPressure ? { log: (event: LogEvent) => {
      if (event.level === "error" || event.queryDurationMillis >= 1000) options.onQueryPressure?.();
    } } : {}),
    dialect: new PostgresDialect({ pool }),
  });
}
