import "dotenv/config";
import { buildApp } from "./app.js";
import { createDb } from "./db/db.js";
import { createMigrator } from "./db/migrator.js";
import { loadConfig } from "./config.js";
import { startIngestRuntime, type IngestRuntime } from "./ingest/runtime.js";
import { BybitClient } from "./ingest/bybit.js";
import { AdaptiveGate } from "./ingest/gate.js";
import { createGatePersistence } from "./ingest/state-persistence.js";
import { RealClock } from "./ingest/clock.js";
import { FetchTransport } from "./ingest/transport.js";
import { BackupManager } from "./backup/routes.js";
import { startCoverageSummaryBuilder } from "./storage/coverage-summaries.js";
import { AggregationWorker, CatchupCapacity, HistoryPageMemory } from "./aggregation/runtime.js";
import { configuredHistoryOwner } from "./aggregation/history-socket.js";
import { ChartLiveHub } from "./ingest/chart-live.js";

const config = loadConfig();
const db = createDb(config.databaseUrl);
// Aggregation shares the service/database, not the raw/API connection budget.
// The first worker owns history/repair plus fresh live; the remaining bounded
// live workers serve fresh only, followed by dedicated catch-up workers.
const aggregationLiveWorkers = Math.max(1, config.aggregation.liveWorkers);
const aggregationCatchupWorkers = Math.max(0, config.aggregation.catchupWorkers);
const aggregationConcurrency = aggregationLiveWorkers + aggregationCatchupWorkers;
const catchupCapacity = new CatchupCapacity(aggregationCatchupWorkers);
const aggregationDb = createDb(config.databaseUrl, {max:aggregationConcurrency,statementTimeoutMs:config.aggregation.statementTimeoutMs,
  applicationName:"market-data-aggregation", prepareAggregationWrites:true, onQueryPressure: () => catchupCapacity.pressure(),
  onConnectionError: err => app.log.error({err}, "market-data aggregation connection lost")});
const aggregationHistoryOwner = configuredHistoryOwner(process.env.HISTORY_DISPATCH_DIR);

const migrator = createMigrator(db);
const migration = await migrator.migrateToLatest();
if (migration.error) {
  console.error("startup migration failed:", migration.error);
  process.exit(1);
}

const clock = new RealClock();
const chartLive = new ChartLiveHub(() => clock.nowMs());
const bybit = new BybitClient(new FetchTransport(config.bybit.requestTimeoutMs),
  new AdaptiveGate(config.bybit.gate, clock, createGatePersistence(db)), clock);
let ingestRuntime: IngestRuntime | undefined;
const app = await buildApp({
  canRunHistory: () => ingestRuntime?.canRunHistory(),
  chartLive,
  db,
  apiKeys: config.apiKeys,
  backfillLimits: config.backfillLimits,
  aggregationLimits: config.aggregation,
  catchupCapacity,
  backupManager: new BackupManager({
    scope: "market-data",
    databaseUrl: config.databaseUrl,
    backupDir: config.backupDir,
    maxUploadBytes: config.backupMaxUploadBytes,
  }),
  exchangeListing: () => bybit.fetchLinearPerpetualUsdtSymbols(),
});
const summaryBuilder = startCoverageSummaryBuilder(db, (error, instrumentId) => {
  app.log.error({ err: error, instrumentId }, "coverage summary page failed; retrying with backoff");
});
const historyMemory = new HistoryPageMemory();
const aggregationWorkers = Array.from({length:aggregationConcurrency},(_,index)=>new AggregationWorker(
  aggregationDb,
  config.aggregation,
  undefined,
  (error)=>app.log.error({err:error},"market-data aggregation"),
  {
    backfillLimits:config.backfillLimits,
    canRunHistory:()=>ingestRuntime?.canRunHistory() ?? true,
    liveOnly:index>0 && index<aggregationLiveWorkers,
    catchupOnly:index>=aggregationLiveWorkers,
    catchupLane:{ capacity:catchupCapacity, index:index-aggregationLiveWorkers },
  },
  historyMemory,
  aggregationHistoryOwner,
));
for(const worker of aggregationWorkers) worker.start();

if (process.env.BYBIT_INGEST_ENABLED === "1") {
  ingestRuntime = await startIngestRuntime({ db, databaseUrl: config.databaseUrl, client: bybit,
    chartLive,
    onFreshInserted: (count) => {
      for (let i = 1; i < aggregationLiveWorkers; i++) {
        if (aggregationWorkers[i]!.wakeFresh() && --count === 0) break;
      }
    },
    fresh: config.bybit.fresh, backfillLimits: config.backfillLimits, aggregationLimits: config.aggregation,
    onEvent: (event, detail) => {
      if (event.endsWith("_failed")) app.log.error({ event, detail }, "market-data ingest");
      else app.log.info({ event, detail }, "market-data ingest");
    },
  });
  app.log.info("bybit ingest runtime started");
}

async function shutdown(): Promise<void> {
  await summaryBuilder.stop();
  await Promise.all(aggregationWorkers.map((worker)=>worker.stop()));
  bybit.close();
  if (ingestRuntime) {
    await ingestRuntime.stop();
  }
  await app.close();
  await db.destroy();
  await aggregationDb.destroy();
}

process.once("SIGINT", () => {
  void shutdown().finally(() => process.exit(0));
});
process.once("SIGTERM", () => {
  void shutdown().finally(() => process.exit(0));
});

app
  .listen({ port: config.port, host: config.host })
  .then((address) => {
    app.log.info(`market-data service listening at ${address}`);
  })
  .catch((error) => {
    app.log.error(error, "failed to start market-data service");
    process.exit(1);
  });
