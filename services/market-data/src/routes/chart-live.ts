import { Type } from "@sinclair/typebox";
import type { FastifyInstance } from "fastify";
import type { Kysely } from "kysely";
import type { MarketDataDB } from "../db/schema.js";
import type { ChartLiveHub } from "../ingest/chart-live.js";
import type { ApiKeyGuard } from "./v1.js";

export function registerChartLive(app: FastifyInstance, db: Kysely<MarketDataDB>, requireApiKey: ApiKeyGuard, hub: ChartLiveHub): void {
  app.get<{ Querystring: { instrumentId: number } }>("/v1/chart/live", {
    onRequest: [requireApiKey],
    schema: { querystring: Type.Object({ instrumentId: Type.Integer({ minimum: 1, maximum: 2_147_483_647 }) }, { additionalProperties: false }),
      description: "Display-only bounded 1m snapshot. Renews a 30s ephemeral WS viewing lease, never collection/history. Up to 10 minutes; cumulative values replace. No event replay. Service authentication required." },
  }, async (request, reply) => {
    const id = request.query.instrumentId;
    reply.header("cache-control", "no-store");
    if (!hub.has(id)) {
      const row = await db.selectFrom("instruments as i").innerJoin("exchanges as e", "e.id", "i.exchange_id")
        .select(["i.symbol", "i.category", "e.code"]).where("i.id", "=", id).executeTakeFirst();
      if (!row) return reply.code(404).send({ error: "instrument_not_found" });
      if (row.code !== "bybit" || row.category !== "linear") return reply.code(422).send({ error: "live_instrument_unsupported" });
      if (!hub.lease(id, row.symbol)) return reply.code(429).send({ error: "chart_live_capacity" });
    }
    return hub.snapshot(id);
  });
}
