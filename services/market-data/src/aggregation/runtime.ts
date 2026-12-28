import { randomUUID } from "node:crypto";
import { availableParallelism } from "node:os";
import { performance } from "node:perf_hooks";
import { sql, type Kysely, type Selectable } from "kysely";
import type { AggregatedCandlesTable, MarketDataDB } from "../db/schema.js";
import { readCandles, WINDOW_PAGE_MINUTES } from "../storage/candles.js";
import { readDenseWindow } from "./dense-window.js";
import { TIMEFRAMES, addMinute, bucketBounds, createAccumulator, project, type Accumulator, type AggregateProjection, type Timeframe } from "./model.js";
import { DEFAULT_AGGREGATION_LIMITS, WINDOW_WARMUP, aggregationBudget, effectiveBounds, liveProgress, reconcileCollectionTargets, validateTimeframes, type AggregationLimits, type LiveProgress } from "./storage.js";
import { topUpBackfillPlans } from "../ingest/plans.js";
import type { BackfillAdmissionLimits } from "../ingest/backfill.js";
import type { HistoryOwner } from "./history-owner.js";

type Job = Selectable<MarketDataDB["aggregation_jobs"]>;
interface Checkpoint {
  version: 1;
  accumulators: Partial<Record<Timeframe, Accumulator>>;
  markedReal?: Partial<Record<Timeframe,number>>;
  ackFrom?: number;
  ackTo?: number;
  live?: LiveProgress;
  historyFloors?: Partial<Record<Timeframe,number>>;
  historyReuseInitialized?: boolean;
  historyCoverage?: {version:1;throughUnix:number};
}
class SourceChanged extends Error {}
class OwnershipLost extends Error {}

function checkpoint(value: unknown): Checkpoint {
  if (!value || typeof value!=="object" || !("version" in value) || value.version!==1 || !("accumulators" in value)
    || !value.accumulators || typeof value.accumulators!=="object") throw new Error("Incompatible aggregation checkpoint");
  const cp=value as Checkpoint;
  liveProgress(cp);
  if(cp.historyFloors!==undefined&&(!cp.historyFloors||typeof cp.historyFloors!=="object"||Array.isArray(cp.historyFloors)
    ||Object.entries(cp.historyFloors).some(([tf,floor])=>!(TIMEFRAMES as readonly string[]).includes(tf)
      ||!Number.isSafeInteger(floor)||Number(floor)<0||Number(floor)%60!==0)))throw new Error("Incompatible aggregation history floors");
  if(cp.historyReuseInitialized!==undefined&&typeof cp.historyReuseInitialized!=="boolean")throw new Error("Incompatible aggregation history reuse marker");
  if(cp.historyCoverage!==undefined&&(!cp.historyCoverage||typeof cp.historyCoverage!=="object"||cp.historyCoverage.version!==1
    ||!Number.isSafeInteger(cp.historyCoverage.throughUnix)||cp.historyCoverage.throughUnix<0||cp.historyCoverage.throughUnix%60!==0))
    throw new Error("Incompatible aggregation history coverage");
  // The pure projection validates every restored accumulator's invariants.
  for(const acc of Object.values(cp.accumulators)) project(acc, Math.max(acc.endTimeUnix, acc.lastMinuteOpenTimeUnix===null?0:acc.lastMinuteOpenTimeUnix+60));
  return cp;
}
async function timeout(db: Kysely<MarketDataDB>, ms: number, disableJit=false) {
  await sql`SELECT set_config('statement_timeout',${String(ms)},true),set_config('lock_timeout',${String(ms)},true),
    set_config('idle_in_transaction_session_timeout',${String(ms)},true)
    ${disableJit ? sql`,set_config('jit','off',true)` : sql``}`.execute(db);
}

/** Estimated incremental JS/driver working set, not RSS or PostgreSQL work_mem. */
export function aggregationPageBudget(pageSize: number, frameCount: number) {
  if (!Number.isSafeInteger(pageSize) || pageSize < 1 || !Number.isInteger(frameCount)
    || frameCount < 1 || frameCount > TIMEFRAMES.length) throw new RangeError("Invalid aggregation page dimensions");
  const bucketBudget = Math.max(128, Math.min(pageSize, 1000));
  const projections = (bucketBudget + 1) * frameCount; // Include one open head per frame.
  // One shared probe/source page plus marker lookup. Per output: projection,
  // quality maps and publication row (4 KiB), SQL parameters and encoding (8 KiB).
  const estimatedBytes = (pageSize + 1) * 4096 + projections * 12288;
  if (!Number.isSafeInteger(estimatedBytes)) throw new RangeError("Aggregation page estimate overflow");
  return { bucketBudget, projections, estimatedBytes };
}

// Dedicated catch-up lanes only. Never preempt a claimed page or gate fresh claims.
export class CatchupCapacity {
  private sample = performance.eventLoopUtilization();
  private sampledAt = performance.now();
  private limit: number;
  private increaseAfter: number;
  private ceiling: number;
  private pressureSource: "database" | "event_loop" | null = null;
  private busy = 0;
  private lastClaimMs: number | null = null;

  constructor(private readonly maximum: number, cpus = availableParallelism()) {
    this.limit = Math.min(maximum, Math.max(1, cpus - 1));
    this.ceiling = this.limit;
    this.increaseAfter = this.sampledAt + 1000;
  }

  pressure(now = performance.now(), source: "database" | "event_loop" = "database"): void {
    this.pressureSource = source;
    this.limit = Math.min(this.maximum, 1);
    this.increaseAfter = now + 2000;
  }

  allows(index: number, now = performance.now(), cpus = availableParallelism(),
    sample = performance.eventLoopUtilization()): boolean {
    if (now - this.sampledAt >= 1000) {
      const active = sample.active - this.sample.active;
      const elapsed = active + sample.idle - this.sample.idle;
      this.sample = sample;
      this.sampledAt = now;
      this.ceiling = Math.min(this.maximum, Math.max(1, cpus - 1));
      if (elapsed <= 0 || active >= elapsed * 0.85) this.pressure(now, "event_loop");
      else if (now >= this.increaseAfter && active < elapsed * 0.65) this.limit++;
      this.limit = Math.min(this.limit, this.ceiling);
    }
    return index < this.limit;
  }

  async trackClaim(work: () => Promise<void>): Promise<void> {
    const start = performance.now();
    this.busy++;
    try { await work(); }
    finally {
      this.busy--;
      this.lastClaimMs = Math.round(performance.now() - start);
    }
  }

  snapshot() {
    return { configured: this.maximum, cpuCeiling: this.ceiling, limit: this.limit, busy: this.busy,
      lastClaimMs: this.lastClaimMs, limitedBy: this.maximum === 0 ? "disabled" : this.limit < this.ceiling
        ? (performance.now() < this.increaseAfter && this.pressureSource ? this.pressureSource : "recovery")
        : this.ceiling < this.maximum ? "cpu" : null };
  }
}

export class HistoryPageMemory {
  private reserved = 0;
  constructor(private readonly available = () => process.availableMemory()) {}

  tryReserve(bytes: number): (() => void) | undefined {
    // Available memory already excludes resident pages. Keep headroom for fresh/API.
    const free = this.available();
    if (!Number.isSafeInteger(free) || free < (512 << 20) + this.reserved + bytes) return;
    this.reserved += bytes;
    return () => { this.reserved -= bytes; };
  }
}

/** Bound gap-only output as well as source rows, in calendar buckets rather
 * than minutes: a sparse monthly-only job still advances whole months. */
function calendarPageEnd(frames: readonly { timeframe: Timeframe; floor: number; ceiling: number }[], cursor: number, end: number, budget: number): number {
  let through=end;
  for(const {timeframe,floor,ceiling} of frames) {
    if(cursor>=ceiling)continue;
    let boundary=bucketBounds(timeframe,Math.max(cursor,floor)).endTimeUnix;
    for(let count=1;count<budget&&boundary<Math.min(through,ceiling);count++)boundary=bucketBounds(timeframe,boundary).endTimeUnix;
    // Once all this TF's requested output fits, its irrelevant tail must not
    // limit the shared raw scan still needed by larger calendar buckets.
    if(boundary<ceiling)through=Math.min(through,boundary);
  }
  return through;
}

/** One bounded page at a time, with durable checkpoints; never owns an ingest
 * client, a raw snapshot in RAM, or a second per-timeframe source scan. */
export class AggregationWorker {
  private stopped=false;
  private wakeAvailable=false;
  private wakePending=false;
  private timer: ReturnType<typeof setInterval>|undefined;
  private active: Promise<number>|undefined;
  private planning: Promise<void>|undefined;
  private historyAllowed=true;
  private liveStreak=0;
  private backgroundTurns=0;
  private refillTurns=0;
  private liveReconcileAfter=0;
  private repairAfter=0;
  private extremaCursor: {instrument_id:number;timeframe:string;lo:string}|undefined;
  constructor(private readonly db: Kysely<MarketDataDB>, private readonly limits: AggregationLimits=DEFAULT_AGGREGATION_LIMITS,
    private readonly now: ()=>number=()=>Math.floor(Date.now()/1000),
    private readonly onError:(error:unknown)=>void=(error)=>console.error("aggregation worker failed",error),
    private readonly hooks: { afterRead?: (job: Job)=>Promise<void>; canRunHistory?:()=>boolean; backfillLimits?: BackfillAdmissionLimits; liveOnly?: boolean; catchupOnly?: boolean; catchupLane?: { capacity: CatchupCapacity; index: number } } = {},
    private readonly historyMemory = new HistoryPageMemory(),
    private readonly historyOwner?: Pick<HistoryOwner, "runPage" | "isBusy">) {}

  start(): void {
    if(this.timer) return;
    const tick=()=>{
      this.wakeAvailable=true;
      // Dedicated fresh lanes yield after each page and stop at the first empty claim.
      if(!this.active)void this.pollOnce(this.hooks.liveOnly ? Infinity : undefined).catch(this.onError);
    };
    this.timer=setInterval(tick,this.limits.tickMs);
    this.timer.unref();
    // Startup schedules only previously requested/saved work; no history job or
    // exchange fetch is implicitly created by migration/service startup.
    tick();
  }
  // At most one extra poll per dedicated lane per tick, even for singleton writes.
  wakeFresh(): boolean {
    if(!this.hooks.liveOnly || !this.timer || !this.wakeAvailable || this.wakePending)return false;
    this.wakeAvailable=false;
    if(this.active)this.wakePending=true;
    else void this.pollOnce(Infinity).catch(this.onError);
    return true;
  }
  async stop(): Promise<void> {
    this.wakePending=false;
    this.stopped=true;if(this.timer)clearInterval(this.timer);this.timer=undefined;
    try {await this.active;}finally {await this.planning;}
  }
  pollOnce(maxPages=64): Promise<number> {
    if(this.active)return this.active;
    if(this.stopped)return Promise.resolve(0);
    this.active=this.poll(maxPages).finally(()=>{
      this.active=undefined;
      // A commit may have raced the snapshot of the final empty claim.
      if(this.wakePending && !this.stopped)void this.pollOnce(Infinity).catch(this.onError);
    });return this.active;
  }
  private async poll(maxPages:number):Promise<number> {
    if(this.hooks.liveOnly) {
      let n=0;
      for(;n<maxPages&&!this.stopped;n++) {
        this.wakePending=false;
        const fresh=await this.claim(false,true);
        if(!fresh)break;
        await this.runPage(fresh);
        await new Promise<void>((resolve)=>setImmediate(resolve));
      }
      return n;
    }
    // A dedicated catch-up lane serves live jobs that are behind the fresh
    // head. It is admitted from the reserved pending budget, so historical
    // backfill/repair cannot occupy every slot and starve live warm-up.
    if(this.hooks.catchupOnly) {
      let n=0;
      for(;n<maxPages&&!this.stopped;n++) {
        const lane = this.hooks.catchupLane;
        if(lane && !lane.capacity.allows(lane.index)) break;
        await this.refreshHistoryAllowed();
        if(!this.historyAllowed) break;
        let job=await this.claim(true,false,true);
        if(!job&&await this.admitLiveWork())job=await this.claim(true,false,true);
        if(!job) break;
        // Give the other lane the next contested page, even across pollOnce(1) calls.
        this.backgroundTurns=job.kind==="history"?1:0;
        if (lane) await lane.capacity.trackClaim(() => this.runPage(job));
        else await this.runPage(job);
        await new Promise<void>((resolve)=>setImmediate(resolve));
      }
      return n;
    }
    // A settings lock or a broken legacy projection must not prevent an
    // already-fresh raw-authoritative owner from committing its next page.
    let n=0;
    if(maxPages>0&&!this.stopped) {
      const fresh=await this.claim(false,true);
      if(fresh){await this.runPage(fresh);n++;this.liveStreak++;}
    }
    try {await reconcileCollectionTargets(this.db);await this.ensureLiveJobs();}
    catch(error){this.onError(new Error("Aggregation live reconciliation failed",{cause:error}));}
    const budget=await aggregationBudget(this.db,this.limits);
    await this.refreshHistoryAllowed(budget);
    if(!this.historyAllowed)await this.db.updateTable("aggregation_jobs").set({error:"waiting_raw_reserve_or_fresh_backpressure"})
      .where("kind","!=","live").where("status","=","queued").execute();
    if(!this.historyAllowed)await sql`UPDATE aggregation_jobs j SET error='waiting_raw_reserve_or_fresh_backpressure'
      WHERE status='queued' AND kind='live' AND NOT (${this.freshLive()})`.execute(this.db);
    for(;n<maxPages&&!this.stopped;n++) {
      if(this.historyAllowed&&!(this.hooks.canRunHistory?.()??true)) {
        this.historyAllowed=false;
        await sql`UPDATE aggregation_jobs j SET error='waiting_raw_reserve_or_fresh_backpressure'
          WHERE status='queued' AND (kind<>'live' OR NOT (${this.freshLive()}))`.execute(this.db);
      }
      let job:(Job & {fresh:boolean})|undefined;
      // Refill before claim: an always-runnable history queue otherwise prevents
      // both catch-up and repair from ever reaching their admission checks.
      if(this.historyAllowed && n%8===0 && (n>0 || Number(budget.pending)>0)) {
        if(this.refillTurns++%4===3)await this.prepareRepair();
        else await this.admitLiveWork();
      }
      // Fresh work owns most turns, but a large initial live catch-up cannot
      // starve already-admitted history/repair forever. Raw pressure still
      // disables every background turn before this quota is considered.
      if(this.historyAllowed&&this.liveStreak>=8) {
        this.liveStreak=0;
        job=await this.claim(true);
        if(!job&&await this.admitLiveWork())job=await this.claim(true);
        if(!job) {
          const advancedDirty=await this.prepareRepair();job=await this.claim(true);
          if(!job&&advancedDirty)continue;
        }
      }
      job??=await this.claim();
      if(!job&&this.historyAllowed&&await this.admitLiveWork())job=await this.claim();
      if(!job&&this.historyAllowed){
        const advancedDirty=await this.prepareRepair();job=await this.claim();
        if(!job&&advancedDirty)continue;
      }
      if(!job)break;
      if(job.fresh)this.liveStreak++;
      else {this.backgroundTurns++;this.liveStreak=0;}
      await this.runPage(job);
      // CPU/DB history yields to the event loop and fresh collector every page.
      await new Promise<void>((resolve)=>setImmediate(resolve));
    }
    this.planAfterFresh();
    return n;
  }
  private async runPage(job:Job & {fresh:boolean}):Promise<void> {
      let release: (() => void) | undefined;
      try {
        if (job.kind === "history" || (job.kind === "live" && !job.fresh)) {
          const owner = job.kind === "history" ? this.historyOwner : undefined;
          const regular = this.limits.pageSize;
          const sizes = [regular];
          if (this.hooks.catchupOnly && job.kind === "history" && job.idempotency_key?.startsWith(WINDOW_WARMUP)
            && job.timeframes.length === 1 && regular >= DEFAULT_AGGREGATION_LIMITS.pageSize) {
            const remaining = (Number(job.effective_to_unix) - Number(job.cursor_unix)) / 60;
            if (remaining > regular && regular < 5000) sizes.unshift(5000);
            if (remaining > 5000) sizes.unshift(Math.min(remaining, WINDOW_PAGE_MINUTES));
          }
          for (const pageSize of sizes) {
            const { estimatedBytes } = aggregationPageBudget(pageSize, job.timeframes.length);
            release = this.historyMemory.tryReserve(estimatedBytes);
            if (!release) continue;
            if (!owner) return await this.step(job, pageSize);
            let started = false;
            let failure: { cause: unknown } | undefined;
            try {
              await owner.runPage(estimatedBytes, async () => {
                started = true;
                // Preserve step errors (including lease loss) independently of release errors.
                try { await this.step(job, pageSize); } catch (cause) { failure = { cause }; }
              });
            } catch (error) {
              this.onError(error);
              if (!started) break;
            }
            if (failure) throw failure.cause;
            if (started) return;
            if (owner.isBusy) break;
            release();
            release = undefined;
          }
          await this.db.updateTable("aggregation_jobs").set({ status: "queued", error: "waiting_history_memory",
            lease_token: null, lease_until: null, updated_at: sql`now()`, not_before: sql`now() + interval '1 second'` })
            .where("id", "=", job.id).where("status", "=", "running").where("lease_token", "=", job.lease_token).execute();
          return;
        }
        await this.step(job, this.limits.pageSize);
      }
      catch(error) {
        if(error instanceof SourceChanged)await this.reset(job);
        else if(!(error instanceof OwnershipLost)) {
          const code=error instanceof Error && "code" in error ? error.code : undefined;
          if(job.kind==="history" && job.idempotency_key?.startsWith(WINDOW_WARMUP) && error instanceof Error &&
            (code==="40001" || code==="40P01" || (code==="57014" && error.message.includes("statement timeout")))) {
            // Keep the source fence: a late minute during the delay must invalidate the saved prefix.
            await this.db.updateTable("aggregation_jobs").set({status:"queued",error:error.message.slice(0,1000),
              lease_token:null,lease_until:null,updated_at:sql`now()`,not_before:sql`now()+interval '30 seconds'`})
              .where("id","=",job.id).where("status","=","running").where("lease_token","=",job.lease_token).execute();
            this.onError(error);
            return;
          }
          await this.db.transaction().execute(async(tx)=>{
            const failed=await tx.updateTable("aggregation_jobs").set({status:"failed",error:String(error instanceof Error?error.message:error).slice(0,1000),
              lease_token:null,lease_until:null,updated_at:new Date()}).where("id","=",job.id).where("lease_token","=",job.lease_token).returning("id").execute();
            if(failed.length)await tx.deleteFrom("aggregation_fences").where("job_id","=",job.id).execute();
          });
          this.onError(error);
        }
      } finally {
        release?.();
      }
  }
  private planAfterFresh():void {
    if(this.stopped||this.planning||!this.historyAllowed||!(this.hooks.canRunHistory?.()??true))return;
    // One worker-owned dispatcher page, independent of fresh polls. A planner
    // scan/lock failure must not reject or delay live pages. Pending work stays
    // durable for a later poll; stop drains the single already-started batch.
    // No browser or enabled exchange runtime is needed to dispatch saved plans.
    this.planning=topUpBackfillPlans(this.db,this.hooks.backfillLimits,undefined,this.limits)
      .then(()=>undefined,(error:unknown)=>{this.onError(new Error("Aggregation history planner failed",{cause:error}));})
      .finally(()=>{this.planning=undefined;});
  }
  private async ensureLiveJobs():Promise<void> {
    const rows=await sql<{instrument_id:number;timeframes:string[];generation:string;failed_id:string|null;failed_stamp:string|null}>`WITH intents AS (
      SELECT instrument_id,array_agg(timeframe ORDER BY timeframe) timeframes,max(revision)::text generation
      FROM aggregation_targets t WHERE enabled AND EXISTS(SELECT 1 FROM collection_targets c WHERE c.instrument_id=t.instrument_id AND c.enabled)
      GROUP BY instrument_id)
      SELECT i.*,f.id failed_id,f.updated_at::text failed_stamp FROM intents i LEFT JOIN LATERAL (
        SELECT id,updated_at,not_before FROM aggregation_jobs WHERE instrument_id=i.instrument_id AND kind='live'
          AND status='failed' AND request_hash='live-intent:'||i.generation ORDER BY updated_at DESC LIMIT 1
      ) f ON true WHERE NOT EXISTS (SELECT 1 FROM aggregation_jobs j WHERE j.instrument_id=i.instrument_id AND j.kind='live'
        AND j.status IN ('queued','running'))
        AND (f.id IS NULL OR (f.updated_at <= now()-interval '30 seconds' AND f.not_before<=now()))
      ORDER BY (i.instrument_id<=${this.liveReconcileAfter}),i.instrument_id LIMIT 128`.execute(this.db);
    for(const row of rows.rows) {
      // Rotate even past incompatible checkpoints so one bad page cannot starve the next.
      this.liveReconcileAfter=row.instrument_id;
      const timeframes=row.timeframes;
      validateTimeframes(timeframes);
      const current=Math.floor(this.now()/60)*60;
      await this.db.transaction().execute(async(tx)=>{
        // Serialize with target mutations, then re-read the saved selection.
        await sql`SELECT pg_advisory_xact_lock(716243921)`.execute(tx);
        if(!await tx.selectFrom("collection_targets").select("instrument_id").where("instrument_id","=",row.instrument_id).where("enabled","=",true).executeTakeFirst())return;
        const tfs=await tx.selectFrom("aggregation_targets").select(["timeframe","revision"]).where("instrument_id","=",row.instrument_id).where("enabled","=",true).execute();
        if(!tfs.length||JSON.stringify(tfs.map((t)=>t.timeframe).sort())!==JSON.stringify([...timeframes].sort()))return;
        const intent=`live-intent:${tfs.reduce((largest,t)=>BigInt(t.revision)>BigInt(largest)?t.revision:largest,"0")}`;
        if(intent!==`live-intent:${row.generation}` || await tx.selectFrom("aggregation_jobs").select("id").where("instrument_id","=",row.instrument_id).where("kind","=","live")
          .where("status","in",["queued","running"]).executeTakeFirst())return;
        // Re-enable catches up the saved disabled interval, rebuilding the
        // containing buckets from canonical minutes rather than trusting the
        // cancelled accumulator's prefix. New settings still don't enable raw.
        const [previous,older]=await tx.selectFrom("aggregation_jobs").selectAll().select([sql<string>`updated_at::text`.as("stamp"),
          sql<boolean>`updated_at<=now()-interval '30 seconds' AND not_before<=now()`.as("retry_due")])
          .where("instrument_id","=",row.instrument_id).where("kind","=","live").where("status","in",["cancelled","failed"]).orderBy("updated_at","desc").limit(2).forUpdate().execute();
        const epoch=await tx.selectFrom("candle_source_identity").select("epoch").where("id","=",1).executeTakeFirstOrThrow();
        const retry=previous?.status==="failed" && previous.request_hash===intent;
        if((retry ? previous.id : null)!==row.failed_id)return;
        if(retry && (!previous.retry_due || previous.stamp!==row.failed_stamp || previous.source_epoch!==epoch.epoch || previous.lease_token || previous.lease_until || previous.stamp===older?.stamp
          || timeframes.length!==TIMEFRAMES.length || !liveProgress(previous.checkpoint)
          || await tx.selectFrom("aggregation_fences").select("job_id").where("job_id","=",previous.id).executeTakeFirst()))return;
        const prior=previous?checkpoint(previous.checkpoint):undefined;
        const floors:LiveProgress["floors"]={};
        let resumed=false;
        for(const tf of timeframes) {
          const pinned=prior?.live?.floors[tf];
          const eligible=previous?.source_epoch===epoch.epoch&&previous.timeframes.includes(tf)
            &&(pinned!==undefined||prior?.accumulators[tf]!==undefined||Number(previous.cursor_unix)>Number(previous.effective_from_unix));
          if(eligible)floors[tf]=Math.max(pinned??bucketBounds(tf,Number(previous.from_unix)).openTimeUnix,
            bucketBounds(tf,Math.min(current,Number(previous.cursor_unix))).openTimeUnix);
          resumed||=eligible;
        }
        const from=Math.min(current,...Object.values(floors)),to=current+60;
        const progress:LiveProgress={version:1,floors,phase:resumed?"catchup":"bootstrap",goalUnix:0,admitted:false,started:false};
        const bounds={from,to:effectiveBounds(timeframes,current,to).to};
        const replacement={instrument_id:row.instrument_id,kind:"live" as const,idempotency_key:null,
          request_hash:intent,timeframes,from_unix:String(from),to_unix:String(to),effective_from_unix:String(bounds.from),
          effective_to_unix:String(bounds.to),cursor_unix:String(bounds.from),checkpoint:{version:1,accumulators:{},live:progress},
          source_epoch:epoch.epoch,source_generation:null,lease_token:null,lease_until:null,error:"waiting_live_admission"};
        // Keep the original failure as evidence. Reuse its successor on recurring failures of the same intent.
        if(retry && older?.status==="failed" && older.request_hash===intent) {
          await tx.updateTable("aggregation_jobs").set({...replacement,status:"queued",updated_at:sql`now()`,not_before:sql`now()`})
            .where("id","=",previous.id).where("status","=","failed").execute();
        } else {
          await tx.insertInto("aggregation_jobs").values({...replacement,id:randomUUID()}).onConflict((oc)=>oc.doNothing()).execute();
        }
      }).catch((cause:unknown)=>{
        if(!row.failed_id)throw cause;
        this.onError(new Error(`Live recovery rejected for instrument ${row.instrument_id}`,{cause}));
      });
    }
  }
  private freshLive() {
    return sql<boolean>`j.kind='live' AND coalesce(j.checkpoint->'live'->>'phase','fresh')='fresh'
      AND coalesce((SELECT extract(epoch FROM w.latest_open_time)::bigint+60 FROM instrument_watermarks w WHERE w.instrument_id=j.instrument_id),j.cursor_unix)
        -j.cursor_unix<=${Math.max(120,this.limits.pageSize*60)}::bigint`;
  }
  /** Admit one finite warm-up/catch-up, under the same queue/disk reserve as history. Intent remains durable when refused. */
  private async admitLiveWork():Promise<boolean> {
    if(!this.historyAllowed)return false;
    const candidate=await sql<{id:string}>`SELECT j.id FROM aggregation_jobs j WHERE kind='live' AND status='queued'
      AND EXISTS(SELECT 1 FROM collection_targets c WHERE c.instrument_id=j.instrument_id AND c.enabled)
      AND NOT (${this.freshLive()}) AND coalesce((checkpoint->'live'->>'admitted')::boolean,false)=false
      AND (not_before<=now() OR EXISTS(SELECT 1 FROM instrument_watermarks w WHERE w.instrument_id=j.instrument_id
        AND extract(epoch FROM w.latest_open_time)::bigint+60>j.cursor_unix)) ORDER BY updated_at,id LIMIT 1`.execute(this.db);
    if(!candidate.rows.length)return false;
    return this.db.transaction().execute(async(tx)=>{
      await timeout(tx,this.limits.statementTimeoutMs);
      await sql`SELECT pg_advisory_xact_lock(716243921)`.execute(tx);
      const job=await tx.selectFrom("aggregation_jobs").selectAll().where("id","=",candidate.rows[0]!.id).forUpdate().executeTakeFirstOrThrow();
      if(job.status!=="queued")return false;
      if(!await tx.selectFrom("collection_targets").select("instrument_id").where("instrument_id","=",job.instrument_id).where("enabled","=",true).executeTakeFirst())return false;
      const cp=checkpoint(job.checkpoint),current=Math.floor(this.now()/60)*60;
      const legacyStarted=Object.keys(cp.accumulators).length>0||Number(job.cursor_unix)>Number(job.effective_from_unix);
      const saved:LiveProgress=cp.live??{version:1,floors:legacyStarted?Object.fromEntries(job.timeframes.map((tf)=>[tf,bucketBounds(tf as Timeframe,Number(job.from_unix)).openTimeUnix])):{},
        phase:legacyStarted?"catchup":"bootstrap",goalUnix:legacyStarted?current:0,admitted:false,started:legacyStarted};
      const floors={...saved.floors};
      for(const tf of job.timeframes){if(floors[tf as Timeframe]===undefined)floors[tf as Timeframe]=bucketBounds(tf as Timeframe,current).openTimeUnix;}
      const cursor=saved.started?Number(job.cursor_unix):Math.min(...Object.values(floors));
      const progress:LiveProgress={...saved,floors,phase:saved.phase==="fresh"?"catchup":saved.phase,goalUnix:Math.max(current,cursor),admitted:true,started:true};
      const b=await aggregationBudget(tx,this.limits),minutes=Math.max(0,progress.goalUnix-cursor)/60;
      const rank=await tx.selectFrom("collection_targets").select(sql<string>`count(*)::text`.as("n"))
        .where("enabled","=",true).where("instrument_id","<=",job.instrument_id).executeTakeFirstOrThrow();
      const allowed=Number(b.pending)<this.limits.maxPendingJobs&&minutes<=this.limits.maxWorkMinutes
        &&Number(rank.n)<=this.limits.maxTargets
        &&Number(b.bytes)+Number(b.reserved)+minutes*this.limits.estimatedBytesPerMinute+this.limits.rawReserveBytes<=this.limits.maxDatabaseBytes;
      await tx.updateTable("aggregation_jobs").set({checkpoint:{...cp,live:allowed?progress:saved},
        ...(!saved.started&&allowed?{cursor_unix:String(cursor),from_unix:String(cursor),effective_from_unix:String(cursor),to_unix:String(current+60),
          effective_to_unix:String(effectiveBounds(job.timeframes as Timeframe[],current,current+60).to)}:{}),
        error:allowed?null:"waiting_live_capacity",updated_at:new Date()})
        .where("id","=",job.id).execute();
      return allowed;
    });
  }
  private async refreshHistoryAllowed(budget?: Awaited<ReturnType<typeof aggregationBudget>>):Promise<void> {
    const b=budget??await aggregationBudget(this.db,this.limits);
    // Consume admitted derived reservations without charging them twice, but
    // keep later raw promises protected. New admission still checks all holds.
    this.historyAllowed=Number(b.bytes)+Number(b.rawReserved)+this.limits.rawReserveBytes<this.limits.maxDatabaseBytes&&(this.hooks.canRunHistory?.()??true);
  }
  private async claim(backgroundOnly=false,freshOnly=false,catchupOnly=false):Promise<(Job & {fresh:boolean})|undefined> {
    return this.db.transaction().execute(async(tx)=>{
      // Compiling the mixed queue predicates can cost more than the claim itself.
      await timeout(tx,this.limits.statementTimeoutMs,!freshOnly);
      const token=randomUUID();
      const eligible=sql`((status='queued' AND (not_before<=now() OR (kind='live'
          AND (j.error IS DISTINCT FROM 'waiting_history_memory' OR (${this.freshLive()})) AND (
          EXISTS(SELECT 1 FROM aggregation_dirty d WHERE d.instrument_id=j.instrument_id AND d.spans &&
            int8multirange(int8range(j.cursor_unix,greatest(j.cursor_unix,${Math.floor(this.now()/60)*60}::bigint),'[)')))
          -- Repair can acknowledge the dirty span before live consumes the minute.
          OR (j.error IS NULL AND j.checkpoint->'live'->>'phase'='fresh'
            AND j.cursor_unix<${Math.floor(this.now()/60)*60}::bigint
            AND EXISTS(SELECT 1 FROM instrument_watermarks w WHERE w.instrument_id=j.instrument_id
              AND w.latest_open_time>=to_timestamp(j.cursor_unix)))
          OR EXISTS(SELECT 1 FROM aggregation_fences f WHERE f.job_id=j.id AND f.generation IS DISTINCT FROM j.source_generation)
          OR EXISTS(SELECT 1 FROM aggregation_heads h WHERE h.instrument_id=j.instrument_id AND h.timeframe=ANY(j.timeframes) AND h.end_time_unix<=${this.now()}::bigint)
        )))) OR (status='running' AND lease_until<now()))`;
      // Fresh-only lanes have one priority. Sort cheap keys first and stop the
      // correlated checks at the first eligible, unlocked row.
      const candidate=freshOnly ? sql`
        SELECT picked.id,true AS fresh FROM (
          SELECT id FROM aggregation_jobs WHERE kind='live' AND (status='queued' OR (status='running' AND lease_until<now()))
          ORDER BY updated_at,id OFFSET 0
        ) ordered CROSS JOIN LATERAL (
          SELECT j.id FROM aggregation_jobs j WHERE j.id=ordered.id AND ${eligible} AND (${this.freshLive()})
            AND EXISTS(SELECT 1 FROM collection_targets c WHERE c.instrument_id=j.instrument_id AND c.enabled)
          FOR UPDATE OF j SKIP LOCKED LIMIT 1
        ) picked LIMIT 1` : sql`
        SELECT j.id,(${this.freshLive()}) AS fresh FROM aggregation_jobs j WHERE ${eligible}
        AND ((${this.freshLive()}) OR (${this.historyAllowed} AND (kind<>'live' OR coalesce((checkpoint->'live'->>'admitted')::boolean,false))))
        AND (kind<>'history' OR NOT ${this.historyOwner?.isBusy ?? false})
        AND (kind<>'live' OR EXISTS(SELECT 1 FROM collection_targets c WHERE c.instrument_id=j.instrument_id AND c.enabled))
        AND (NOT ${backgroundOnly} OR NOT (${this.freshLive()}))
        AND (NOT ${catchupOnly} OR ((kind='live' AND NOT (${this.freshLive()}))
          OR (kind='history' AND idempotency_key LIKE 'live-warmup:%')))
        ORDER BY CASE WHEN (${this.freshLive()}) THEN 0
          WHEN ${catchupOnly} THEN CASE WHEN kind=${this.backgroundTurns===0?"history":"live"} THEN 1 ELSE 2 END
          WHEN kind=${["history","live","live","repair"][this.backgroundTurns%4]} THEN 1 ELSE 2 END,j.updated_at,j.id FOR UPDATE SKIP LOCKED LIMIT 1`;
      const result=await sql<Job & {fresh:boolean}>`WITH candidate AS (${candidate}
      ) UPDATE aggregation_jobs j SET status='running',lease_token=${token}::uuid,error=NULL,
        lease_until=now()+${this.limits.leaseMs}*interval '1 millisecond',updated_at=now()
        FROM candidate c WHERE j.id=c.id RETURNING j.*,c.fresh`.execute(tx);
      return result.rows[0];
    });
  }
  private async clearPublishedMinute(first:number,through:number):Promise<boolean> {
    const frames=JSON.stringify(TIMEFRAMES.map(tf=>({tf,lo:bucketBounds(tf,through-60).openTimeUnix})));
    // Prove coverage before taking any dirty locks. Recheck the exact mutation
    // under lock; a new generation or a sibling span needs its own inspection.
    const result=await sql<{instrument_id:number}>`WITH batch AS MATERIALIZED (
      SELECT instrument_id,generation,spans FROM aggregation_dirty WHERE instrument_id>=${first}
        AND spans=int8multirange(int8range(${through-60}::bigint,${through}::bigint,'[)'))
      ORDER BY instrument_id LIMIT 64
    ), proven AS MATERIALIZED (
      SELECT b.* FROM batch b WHERE NOT EXISTS (SELECT 1 FROM aggregation_jobs j
        WHERE j.instrument_id=b.instrument_id AND j.kind='repair' AND j.status IN ('queued','running'))
      AND NOT EXISTS (SELECT 1 FROM jsonb_to_recordset(${frames}::jsonb) k(tf text,lo bigint) WHERE NOT EXISTS (
        SELECT 1 FROM (SELECT * FROM aggregated_candles UNION ALL SELECT * FROM aggregation_heads) c
        WHERE c.instrument_id=b.instrument_id AND c.timeframe=k.tf AND c.open_time_unix=k.lo
          AND c.revision>b.generation AND (c.provenance->>'sourceThroughUnix')::bigint>=${through}::bigint))
    ), locked AS MATERIALIZED (
      SELECT d.instrument_id,d.generation FROM aggregation_dirty d JOIN proven p USING(instrument_id,generation,spans)
      ORDER BY d.instrument_id FOR UPDATE OF d SKIP LOCKED
    ) DELETE FROM aggregation_dirty d USING locked l WHERE d.instrument_id=l.instrument_id AND d.generation=l.generation
      RETURNING d.instrument_id`.execute(this.db);
    return result.rows.some(row=>row.instrument_id===first);
  }
  private async prepareRepair():Promise<boolean> {
    // Each new batch refreshes updated_at even for outstanding late minutes.
    // Rotate instruments, but keep the earliest dirty span first within each one.
    const nextDirty=()=>sql<{instrument_id:number;generation:string;lo:string;hi:string}>`SELECT d.instrument_id,d.generation::text,
      lower(r)::text lo,upper(r)::text hi FROM aggregation_dirty d CROSS JOIN LATERAL unnest(d.spans) r
      WHERE NOT EXISTS(SELECT 1 FROM aggregation_jobs j WHERE j.instrument_id=d.instrument_id AND j.kind='repair' AND j.status IN ('queued','running'))
      ORDER BY (d.instrument_id<=${this.repairAfter}),d.instrument_id,lower(r) LIMIT 1`.execute(this.db);
    let d=(await nextDirty()).rows[0];
    if(!d&&await this.enqueueExtremaRepair())d=(await nextDirty()).rows[0];
    if(!d)return false;
    this.repairAfter=d.instrument_id;
    const closed=Math.floor(this.now()/60)*60;
    if(Number(d.lo)===closed-60&&Number(d.hi)===closed&&await this.clearPublishedMinute(d.instrument_id,closed))return true;
    // Ownership is not a request to rebuild. It only identifies buckets to
    // inspect, including empty interiors with no OHLCV row. The actual repair
    // selector below is per timeframe AND bucket, not an unconditional fallback.
    const ownership=(lo:number,hi:number,firstOnly:boolean)=>{
      const frames=JSON.stringify(TIMEFRAMES.map((timeframe)=>({timeframe,from:bucketBounds(timeframe,lo).openTimeUnix})));
      // Exact per-TF bucket lower bounds let the primary key serve point/range
      // probes. A normal minute does not scan a month's derived rows either.
      const saved=(table:"aggregated_candles"|"aggregation_heads")=>sql`SELECT c.timeframe,c.open_time_unix lo,c.end_time_unix hi
        FROM jsonb_to_recordset(${frames}::jsonb) b(timeframe text,"from" bigint) CROSS JOIN LATERAL (
          SELECT timeframe,open_time_unix,end_time_unix FROM ${sql.table(table)} c
          WHERE instrument_id=${d.instrument_id} AND c.timeframe=b.timeframe AND c.open_time_unix>=b."from"
            AND c.open_time_unix<${hi}::bigint AND c.end_time_unix>${lo}::bigint ORDER BY open_time_unix LIMIT ${firstOnly?1:722}
        ) c`;
      return sql`${saved("aggregated_candles")} UNION ALL ${saved("aggregation_heads")}
        UNION ALL SELECT tf.timeframe,CASE WHEN kind='live' THEN greatest(effective_from_unix,
          coalesce((checkpoint->'live'->'floors'->>tf.timeframe)::bigint,effective_from_unix)) ELSE effective_from_unix END lo,
          CASE WHEN kind='live' THEN cursor_unix ELSE least(cursor_unix,effective_to_unix) END hi
        FROM aggregation_jobs CROSS JOIN LATERAL unnest(timeframes) tf(timeframe)
        WHERE instrument_id=${d.instrument_id} AND kind IN ('history','live') AND cursor_unix>greatest(effective_from_unix,
          CASE WHEN kind='live' THEN coalesce((checkpoint->'live'->'floors'->>tf.timeframe)::bigint,effective_from_unix) ELSE effective_from_unix END)
          AND effective_from_unix<${hi}::bigint AND (CASE WHEN kind='live' THEN cursor_unix ELSE least(cursor_unix,effective_to_unix) END)>${lo}::bigint`;
    };
    const first=await sql<{lo:string|null}>`WITH ownership AS (${ownership(Number(d.lo),Number(d.hi),true)}) SELECT min(greatest(lo,${d.lo}::bigint))::text lo
      FROM ownership WHERE lo<${d.hi}::bigint AND hi>${d.lo}::bigint`.execute(this.db);
    const clear=async(to:number)=>this.db.transaction().execute(async(tx)=>{
      // Only the inspected prefix/span is known current or unowned. Sibling
      // spans and any newly committed mutation survive this generation CAS.
      await sql`UPDATE aggregation_dirty SET spans=spans-int8multirange(int8range(${d.lo}::bigint,${to}::bigint,'[)'))
        WHERE instrument_id=${d.instrument_id} AND generation=${d.generation}::bigint`.execute(tx);
      await sql`DELETE FROM aggregation_dirty WHERE instrument_id=${d.instrument_id} AND generation=${d.generation}::bigint AND spans='{}'::int8multirange`.execute(tx);
    });
    if(first.rows[0]!.lo===null){await clear(Number(d.hi));return true;}
    const from=Number(first.rows[0]!.lo),to=Math.min(Number(d.hi),(Math.floor(from/86400)+1)*86400);
    // A single UTC day has a finite number of minute-aligned ownership ranges
    // and at most 720 2m buckets. Neither history nor source rows enter RAM.
    const owners=await sql<{timeframe:string;lo:string;hi:string}>`WITH ownership AS (${ownership(from,to,false)}), merged AS (
      SELECT timeframe,range_agg(int8range(greatest(lo,${from}::bigint),least(hi,${to}::bigint),'[)')) spans
        FROM ownership WHERE lo<${to}::bigint AND hi>${from}::bigint GROUP BY timeframe
      ) SELECT timeframe,lower(r)::text lo,upper(r)::text hi FROM merged CROSS JOIN LATERAL unnest(spans) r`.execute(this.db);
    const ownedTfs=[...new Set(owners.rows.map((r)=>r.timeframe))];validateTimeframes(ownedTfs);
    const keys=new Map<string,{timeframe:Timeframe;open:number;through:number}>();
    for(const tf of ownedTfs)for(const range of owners.rows.filter((r)=>r.timeframe===tf)) {
      let bucket=bucketBounds(tf,Number(range.lo));
      while(bucket.openTimeUnix<Number(range.hi)) {
        const key=`${tf}:${bucket.openTimeUnix}`;
        const through=Math.min(Number(range.hi),bucket.endTimeUnix,Math.floor(this.now()/60)*60);
        keys.set(key,{timeframe:tf,open:bucket.openTimeUnix,through:Math.max(keys.get(key)?.through??0,through)});
        bucket=bucketBounds(tf,bucket.endTimeUnix);
      }
    }
    const inspected=await sql<{timeframe:Timeframe;current:boolean}>`SELECT k.timeframe,EXISTS (
      SELECT 1 FROM (SELECT * FROM aggregated_candles UNION ALL SELECT * FROM aggregation_heads) c
      WHERE c.instrument_id=${d.instrument_id} AND c.timeframe=k.timeframe AND c.open_time_unix=k.open
        AND c.revision>${d.generation}::bigint AND coalesce((c.provenance->>'sourceThroughUnix')::bigint,0)>=k.through
      ) current FROM jsonb_to_recordset(${JSON.stringify([...keys.values()])}::jsonb) k(timeframe text,open bigint,through bigint)`.execute(this.db);
    const tfs=[...new Set(inspected.rows.filter((r)=>!r.current).map((r)=>r.timeframe))];
    if(!tfs.length){await clear(to);return true;}
    validateTimeframes(tfs);
    const bounds=effectiveBounds(tfs,from,to);
    await this.db.transaction().execute(async(tx)=>{
      // Verify that the metadata inspection still refers to the same source
      // generation, then fence its ACK interval before releasing the barrier.
      // No raw/history scan is performed while source writers are excluded.
      await timeout(tx,this.limits.statementTimeoutMs);
      await sql`SELECT pg_advisory_xact_lock(716243921)`.execute(tx);
      const budget=await aggregationBudget(tx,this.limits),minutes=(bounds.to-bounds.from)/60;
      if(Number(budget.pending)>=this.limits.maxPendingJobs||minutes>this.limits.maxWorkMinutes
        ||Number(budget.bytes)+Number(budget.reserved)+minutes*this.limits.estimatedBytesPerMinute+this.limits.rawReserveBytes>this.limits.maxDatabaseBytes)return;
      await sql`SELECT pg_advisory_xact_lock(716243922,${d.instrument_id})`.execute(tx);
      const current=await tx.selectFrom("aggregation_dirty").select("generation").where("instrument_id","=",d.instrument_id).forUpdate().executeTakeFirst();
      if(current?.generation!==d.generation)return;
      const epoch=await tx.selectFrom("candle_source_identity").select("epoch").where("id","=",1).executeTakeFirstOrThrow();
      const job=await tx.insertInto("aggregation_jobs").values({id:randomUUID(),instrument_id:d.instrument_id,kind:"repair",idempotency_key:null,request_hash:"repair-v1",
        timeframes:tfs,from_unix:String(from),to_unix:String(to),effective_from_unix:String(bounds.from),effective_to_unix:String(bounds.to),cursor_unix:String(bounds.from),
        checkpoint:{version:1,accumulators:{},ackFrom:from,ackTo:to},source_epoch:epoch.epoch,source_generation:null,lease_token:null,lease_until:null,error:null})
        .onConflict((oc)=>oc.doNothing()).returning("id").executeTakeFirst();
      if(!job)return;
      const fence=await tx.insertInto("aggregation_fences").values({job_id:job.id,instrument_id:d.instrument_id,from_unix:String(from),to_unix:String(to)})
        .returning("generation").executeTakeFirstOrThrow();
      await tx.updateTable("aggregation_jobs").set({source_generation:fence.generation}).where("id","=",job.id).execute();
      if(from>Number(d.lo))await sql`UPDATE aggregation_dirty SET spans=spans-int8multirange(int8range(${d.lo}::bigint,${from}::bigint,'[)'))
        WHERE instrument_id=${d.instrument_id}`.execute(tx);
    });
    return true;
  }
  /** Walk the primary key newest-first within each stream. Limit before filtering:
   * even an empty repair queue must not scan the full history on every poll. */
  private async enqueueExtremaRepair():Promise<boolean> {
    const cursor=this.extremaCursor;
    const candidate=await sql<{instrument_id:number;timeframe:string;lo:string;hi:string;repair:boolean}>`WITH page AS MATERIALIZED (
      SELECT instrument_id,timeframe,open_time_unix,end_time_unix,real_minutes,provenance
      FROM aggregated_candles
      ${cursor?sql`WHERE (instrument_id,timeframe,open_time_unix)<(${cursor.instrument_id},${cursor.timeframe},${cursor.lo}::bigint)`:sql``}
      ORDER BY instrument_id DESC,timeframe DESC,open_time_unix DESC LIMIT 256
    ), candidates AS (
      SELECT c.instrument_id,c.timeframe,c.open_time_unix lo,c.end_time_unix hi,true AS repair
      FROM page c LEFT JOIN aggregation_targets t
        ON t.instrument_id=c.instrument_id AND t.timeframe=c.timeframe
      WHERE c.real_minutes>0 AND (c.provenance->>'highTimeUnix' IS NULL OR c.provenance->>'lowTimeUnix' IS NULL)
        AND NOT EXISTS(SELECT 1 FROM aggregation_dirty d WHERE d.instrument_id=c.instrument_id
          AND d.spans && int8multirange(int8range(c.open_time_unix,c.end_time_unix,'[)')))
        AND NOT EXISTS(SELECT 1 FROM aggregation_jobs j WHERE j.instrument_id=c.instrument_id
          AND j.kind='repair' AND j.status IN ('queued','running'))
      ORDER BY coalesce(t.enabled,false) DESC,c.end_time_unix DESC,c.instrument_id,c.timeframe LIMIT 1
    ) SELECT instrument_id,timeframe,lo::text,hi::text,repair FROM candidates
      UNION ALL (SELECT instrument_id,timeframe,open_time_unix::text,end_time_unix::text,false FROM page
        ORDER BY instrument_id DESC,timeframe DESC,page.open_time_unix DESC OFFSET 255 LIMIT 1)`.execute(this.db);
    const row=candidate.rows.find(r=>r.repair);
    if(!row){this.extremaCursor=candidate.rows[0];return false;}
    await sql`INSERT INTO aggregation_dirty(instrument_id,spans)
      VALUES(${row.instrument_id},int8multirange(int8range(${row.lo}::bigint,${row.hi}::bigint,'[)')))
      ON CONFLICT(instrument_id) DO UPDATE SET spans=aggregation_dirty.spans+excluded.spans,
        generation=nextval('aggregation_generation_seq'),updated_at=now()`.execute(this.db);
    return true;
  }
  private async initializeHistoryReuse(input:Job):Promise<Job|undefined> {
    return this.db.transaction().execute(async(tx)=>{
      await timeout(tx,this.limits.statementTimeoutMs);
      const owned=async()=>{
        const row=await tx.selectFrom("aggregation_jobs").selectAll().where("id","=",input.id).forUpdate().executeTakeFirstOrThrow();
        if(row.status!=="running"||row.lease_token!==input.lease_token)throw new OwnershipLost();
        return row;
      };
      let job=await owned();
      if(job.kind!=="history")return job;
      const pristine=async(row:Job)=>{
        const cp=checkpoint(row.checkpoint);
        return Number(row.cursor_unix)===Number(row.effective_from_unix)&&row.source_generation===null
          &&Object.keys(cp.accumulators).length===0&&cp.historyReuseInitialized===undefined
          &&!await tx.selectFrom("aggregation_fences").select("job_id").where("job_id","=",row.id).executeTakeFirst();
      };
      if(!await pristine(job))return job;
      await sql`SELECT pg_advisory_xact_lock(716243922,${job.instrument_id})`.execute(tx);
      job=await owned();
      if(!await pristine(job))return job;
      const epoch=await tx.selectFrom("candle_source_identity").select("epoch").where("id","=",1).executeTakeFirstOrThrow();
      if(epoch.epoch!==job.source_epoch)throw new Error("Aggregation source epoch changed; explicit new work is required");
      const candidate=await sql<Job>`SELECT j.* FROM aggregation_jobs j
        WHERE j.instrument_id=${job.instrument_id} AND j.kind='history' AND j.status='done' AND j.id<>${job.id}
          AND j.source_epoch=${job.source_epoch} AND j.from_unix<=${job.from_unix} AND j.timeframes@>${job.timeframes}::text[]
          AND least(j.cursor_unix,j.to_unix,${job.to_unix}::bigint)>${job.from_unix}::bigint
          AND ((j.checkpoint->'historyReuseInitialized' IS NULL AND j.checkpoint->'historyCoverage' IS NULL) OR (
            jsonb_typeof(j.checkpoint->'historyCoverage')='object'
            AND j.checkpoint->'historyCoverage'->>'version'='1'
            AND j.checkpoint->'historyCoverage'->>'throughUnix'~'^(0|[1-9][0-9]{0,14})$'
            AND (j.checkpoint->'historyCoverage'->>'throughUnix')::bigint=j.cursor_unix))
        ORDER BY least(j.cursor_unix,j.to_unix,${job.to_unix}::bigint) DESC,j.id LIMIT 1`.execute(tx);
      const donor=candidate.rows[0];
      let floors:Checkpoint["historyFloors"];
      let cursor=Number(job.effective_from_unix);
      if(donor) {
        const coverageEnd=Math.min(Number(donor.cursor_unix),Number(donor.to_unix),Number(job.to_unix));
        const dirty=await tx.selectFrom("aggregation_dirty").select("instrument_id").where("instrument_id","=",job.instrument_id)
          .where(sql<boolean>`spans && int8multirange(int8range(${job.effective_from_unix}::bigint,${coverageEnd}::bigint,'[)'))`).executeTakeFirst();
        if(!dirty) {
          floors=Object.fromEntries(job.timeframes.map((tf)=>[tf,Math.max(bucketBounds(tf as Timeframe,Number(job.from_unix)).openTimeUnix,
            bucketBounds(tf as Timeframe,coverageEnd-60).openTimeUnix)]));
          cursor=Math.min(...Object.values(floors));
        }
      }
      const cp=checkpoint(job.checkpoint);
      return (await tx.updateTable("aggregation_jobs").set({cursor_unix:String(cursor),
        checkpoint:{...cp,...(floors?{historyFloors:floors}:{}),historyReuseInitialized:true},updated_at:new Date()})
        .where("id","=",job.id).where("lease_token","=",job.lease_token).returningAll().executeTakeFirstOrThrow());
    });
  }
  private async step(input:Job, pageSize:number):Promise<void> {
    let job=input;
    if(job.kind==="history") {
      const initialized=await this.initializeHistoryReuse(job);
      if(!initialized)return;
      job=initialized;
    }
    validateTimeframes(job.timeframes);
    const tfs=job.timeframes,cp=checkpoint(job.checkpoint),now=this.now();
    const cursor=Number(job.cursor_unix);
    let end=Math.min(Number(job.effective_to_unix),Math.floor(now/60)*60),availableEnd=end;
    if(job.kind==="live") {
      const latest=await this.db.selectFrom("instrument_watermarks").select("latest_open_time").where("instrument_id","=",job.instrument_id).executeTakeFirst();
      // Do not consume a not-yet-committed final minute as a hole on every tick.
      end=Math.max(cursor,Math.min(Math.floor(now/60)*60,latest?.latest_open_time?latest.latest_open_time.getTime()/1000+60:cursor));
      availableEnd=end;
      if(cp.live&&cp.live.phase!=="fresh")end=Math.min(end,cp.live.goalUnix);
    }
    if(job.kind!=="live"&&end<Number(job.effective_to_unix)) {
      // Future requested boundary buckets can still have a saved mutable head,
      // but historical jobs read only presently CLOSED canonical minutes.
      end=Math.max(cursor,end);
    }
    // A key-only probe chooses THIS page's interval outside every source lock.
    // The real canonical read is established only after the registration
    // barrier commits. Inserts before registration are included by that read;
    // inserts after registration invalidate the page. Unread month tails never
    // reset a retained prefix merely because a new live close arrived there.
    // Tiny source pages need not turn sparse gaps into minute-sized work.
    // Even an arbitrarily long empty history owns at most this many buckets
    // per TF (+ one retained/open head) in RAM and in the publication payload.
    const {bucketBudget}=aggregationPageBudget(pageSize,tfs.length);
    // A requested monthly prefix is raw input for that month, not a request
    // for thousands of earlier 2m outputs. Budget and traverse each TF only
    // from its own admitted bucket interval. Live's original demand is a lower
    // bound, not an upper bound on later ticks. Its shared W/M source prefix
    // must never publish an older, unread monthly bucket over saved history.
    const frames=tfs.map((timeframe)=>({timeframe,floor:(job.kind==="history"&&cp.historyReuseInitialized?cp.historyFloors?.[timeframe]:undefined)
      ??cp.live?.floors[timeframe]??bucketBounds(timeframe,Number(job.from_unix)).openTimeUnix,
      ceiling:job.kind==="live"?Infinity:bucketBounds(timeframe,Number(job.to_unix)-60).endTimeUnix}));
    const calendarEnd=calendarPageEnd(frames,cursor,end,bucketBudget);
    const probe=cursor<calendarEnd?await this.db.selectFrom("candles").select("open_time").where("instrument_id","=",job.instrument_id)
      .where("open_time",">=",new Date(cursor*1000)).where("open_time","<",new Date(calendarEnd*1000))
      .orderBy("open_time").offset(pageSize-1).limit(2).execute():[];
    const readEnd=probe.length===2?probe[0]!.open_time.getTime()/1000+60:calendarEnd;
    const fenceEnd=job.kind==="repair"?Math.max(readEnd,cp.ackTo??readEnd):readEnd;
    // Repair ACK covers the whole requested dirty interval, so its dependency
    // fence retains already-published pages until ACK. History/live may trim
    // completed buckets because they NEVER clear those dirty ranges.
    const from=job.kind==="repair"?Number(job.effective_from_unix):Math.min(cursor,...Object.values(cp.accumulators).map((a)=>a.openTimeUnix));
    const generation=await this.db.transaction().execute(async(tx)=>{
      await timeout(tx,this.limits.statementTimeoutMs);
      // Source trigger uses this lock even when no fence existed. Establishing
      // the read interval AFTER that transaction commits closes the baseline
      // and interval-extension race, without scanning under writer locks.
      await sql`SELECT pg_advisory_xact_lock(716243922,${job.instrument_id})`.execute(tx);
      const owned=await tx.selectFrom("aggregation_jobs").select(["status","lease_token"]).where("id","=",job.id).forUpdate().executeTakeFirstOrThrow();
      if(owned.status!=="running"||owned.lease_token!==job.lease_token)throw new OwnershipLost();
      const epoch=await tx.selectFrom("candle_source_identity").select("epoch").where("id","=",1).executeTakeFirstOrThrow();
      if(epoch.epoch!==job.source_epoch)throw new Error("Aggregation source epoch changed; explicit new work is required");
      const extend=tx.updateTable("aggregation_fences").set({from_unix:String(from),to_unix:String(fenceEnd)}).where("job_id","=",job.id);
      if(job.kind==="live" && job.source_generation!==null) {
        // UPDATE locks the fence and rechecks the generation after a concurrent write.
        const updated=await extend.where("generation","=",job.source_generation).returning("generation").executeTakeFirst();
        if(!updated)throw new SourceChanged();
        return updated.generation;
      }
      let fence=await tx.selectFrom("aggregation_fences").selectAll().where("job_id","=",job.id).forUpdate().executeTakeFirst();
      if(!fence) {
        if(job.source_generation!==null)throw new SourceChanged();
        fence=await tx.insertInto("aggregation_fences").values({job_id:job.id,instrument_id:job.instrument_id,from_unix:String(from),to_unix:String(fenceEnd)})
          .returningAll().executeTakeFirstOrThrow();
      } else {
        if(job.source_generation!==null&&fence.generation!==job.source_generation)throw new SourceChanged();
        // Extend the protected dependency interval BEFORE the next source read.
        // Existing prefix is still protected; inserts outside it do not starve us.
        await extend.execute();
      }
      return fence.generation;
    });
    const frame = frames.length === 1 ? frames[0] : undefined;
    const dense = this.hooks.catchupOnly && job.kind === "history" && job.idempotency_key?.startsWith(WINDOW_WARMUP)
      && frame && !Object.keys(cp.accumulators).length && cursor >= frame.floor && readEnd <= frame.ceiling
      && readEnd <= now && readEnd > cursor && readEnd - cursor <= pageSize * 60
      ? await readDenseWindow(this.db, job.instrument_id, frame.timeframe, cursor, readEnd) : undefined;
    const source=!dense&&cursor<readEnd?await readCandles(this.db,{instrumentId:job.instrument_id,from:new Date(cursor*1000),to:new Date(readEnd*1000),limit:pageSize},
      pageSize>5000?"window-warmup":undefined)
      :{candles:[],nextCursorUnix:null};
    await this.hooks.afterRead?.(job);
    const through=source.nextCursorUnix===null?readEnd:source.candles.at(-1)!.openTimeUnix+60;
    const states:Checkpoint={...cp,accumulators:{...cp.accumulators},markedReal:{...cp.markedReal}};
    if(job.kind==="live"&&!states.live)states.live={version:1,floors:Object.fromEntries(frames.map((frame)=>[frame.timeframe,frame.floor])),
      phase:"fresh",goalUnix:Math.floor(now/60)*60,admitted:false,started:true};
    const published:AggregateProjection[]=[];
    const markedByBucket=new Map<string,number>();
    // Reuse this finite page's overlapping intervals instead of rescanning the
    // base table per minute. PostgreSQL owns the statement-lived, demand-driven
    // candidate tuplestore (work_mem, then spill); only page-sized flags leave it.
    const markedMinutes=source.candles.length ? await sql<{at:string}>`WITH candidates AS MATERIALIZED (
      SELECT g.from_ts,g.to_ts FROM gap_verifications g
      WHERE g.instrument_id=${job.instrument_id} AND g.kind='no_trade'
        AND g.from_ts<=to_timestamp(${source.candles.at(-1)!.openTimeUnix}) AND g.to_ts>=to_timestamp(${source.candles[0]!.openTimeUnix})
    ) SELECT p.at::text FROM unnest(${source.candles.map(c=>c.openTimeUnix)}::bigint[]) p(at)
      WHERE EXISTS(SELECT 1 FROM candidates g WHERE g.from_ts<=to_timestamp(p.at) AND g.to_ts>=to_timestamp(p.at))`.execute(this.db):{rows:[]};
    const marked=new Set(markedMinutes.rows.map((m)=>Number(m.at)));
    const publish=(acc:Accumulator)=>{published.push(project(acc,now));markedByBucket.set(`${acc.timeframe}:${acc.openTimeUnix}`,states.markedReal?.[acc.timeframe]??0);};
    const relevant=(tf:Timeframe,open:number,bucketEnd:number)=> {
      if(job.kind==="live")return bucketEnd>(states.live!.floors[tf]??Number(job.from_unix));
      return open<Number(job.to_unix)&&bucketEnd>Number(job.from_unix);
    };
    const finished=source.nextCursorUnix===null&&readEnd===end;
    for(const {timeframe:tf,floor,ceiling} of frames) {
      if (dense) {
        states.markedReal![tf] = 0;
        for (const bucket of dense) publish(bucket);
        if (through < ceiling) states.accumulators[tf] = createAccumulator(tf, through);
        continue;
      }
      const retained=states.accumulators[tf];
      const initial=retained&&retained.openTimeUnix>=floor&&retained.openTimeUnix<ceiling?retained:undefined;
      // Older checkpoints can hold an irrelevant pre-request bucket. Jump to
      // its floor rather than enumerating that empty tail in one large batch.
      if(!initial)states.markedReal![tf]=0;
      if(!initial&&(through<floor||cursor>=ceiling)){delete states.accumulators[tf];continue;}
      let acc=initial??createAccumulator(tf,Math.max(cursor,floor));
      const advance=()=>{
        if(relevant(tf,acc.openTimeUnix,acc.endTimeUnix))publish(acc);
        acc=createAccumulator(tf,acc.endTimeUnix);
        states.markedReal![tf]=0;
      };
      for(const candle of source.candles) {
        if(candle.openTimeUnix>=ceiling)break;
        // A smaller head can roll over by wall clock while a larger head/cursor
        // still waits for a final source minute. Its late close belongs to the
        // published smaller bucket (durable repair), not the new head.
        if(candle.openTimeUnix<acc.openTimeUnix)continue;
        // Never jump directly to the next real candle: empty interior buckets
        // are saved coverage too. readEnd bounds this traversal before reading.
        while(candle.openTimeUnix>=acc.endTimeUnix)advance();
        acc=addMinute(acc,candle);
        if(marked.has(candle.openTimeUnix))states.markedReal![tf]=(states.markedReal![tf]??0)+1;
      }
      // Include all consumed trailing/entirely empty buckets, even when this
      // page has no real candle. Checkpoint the one remaining partial bucket.
      while(acc.endTimeUnix<=Math.min(through,ceiling))advance();
      if(acc.openTimeUnix<ceiling)states.accumulators[tf]=acc;
      else {delete states.accumulators[tf];states.markedReal![tf]=0;}
    }
    // At the live watermark, roll the visible head by clock without consuming
    // absent minutes. Keep the accumulator so late raw input completes it.
    const heads=Object.values(states.accumulators).filter((acc)=>acc.endTimeUnix>now&&relevant(acc.timeframe,acc.openTimeUnix,acc.endTimeUnix)).map((acc)=>project(acc,now));
    for(const p of heads)markedByBucket.set(`${p.timeframe}:${p.openTimeUnix}`,states.markedReal?.[p.timeframe]??0);
    const liveEdge=job.kind==="live"&&finished&&through===availableEnd&&cp.live?.phase==="fresh";
    if(liveEdge)for(const acc of Object.values(states.accumulators)) {
      if(acc.endTimeUnix>now||!relevant(acc.timeframe,acc.openTimeUnix,acc.endTimeUnix))continue;
      publish(acc);
      heads.push(project(createAccumulator(acc.timeframe,now),now));
    }
    const unchangedLive=job.kind==="live"&&job.source_generation!==null&&source.candles.length===0&&through===cursor&&published.length===0;
    const rows=unchangedLive?[]:await this.projections(job,[...published,...heads],generation,through,markedByBucket);
    let liveError:string|null=null;
    if(states.live&&job.kind==="live"&&finished) {
      if(through>=states.live.goalUnix){
        states.live={...states.live,phase:availableEnd>through?"catchup":"fresh",admitted:false};
        if(availableEnd>through)liveError="waiting_live_admission";
      }
      else {states.live={...states.live,admitted:false};liveError="waiting_raw";}
    }
    await this.db.transaction().execute(async(tx)=>{
      await timeout(tx,this.limits.statementTimeoutMs);
      // Publication is serialized per instrument, separately from the source
      // registration gate. Thus published revision allocation/commit order is
      // monotonic even for disjoint buckets of overlapping independent jobs.
      await sql`SELECT pg_advisory_xact_lock(716243923,${job.instrument_id})`.execute(tx);
      const owned=await tx.selectFrom("aggregation_jobs").select(["status","lease_token"]).where("id","=",job.id).forUpdate().executeTakeFirstOrThrow();
      if(owned.status!=="running"||owned.lease_token!==job.lease_token)throw new OwnershipLost();
      if(job.kind==="live") {
        const gate=(await sql<{generation:string|null}>`SELECT
          (SELECT generation FROM aggregation_fences WHERE job_id=${job.id} FOR UPDATE) AS generation
          FROM collection_targets WHERE instrument_id=${job.instrument_id} AND enabled`.execute(tx)).rows[0];
        if(!gate)throw new OwnershipLost();
        if(gate.generation!==generation)throw new SourceChanged();
      } else {
        const fence=await tx.selectFrom("aggregation_fences").select("generation").where("job_id","=",job.id).forUpdate().executeTakeFirst();
        if(fence?.generation!==generation)throw new SourceChanged();
      }
      // Take a fresh snapshot after any fence wait. Live intent changes serialize on the job lock.
      const identity=tx.selectFrom("candle_source_identity").select("epoch").where("id","=",1);
      const epoch=await identity.$if(job.kind==="live",q=>q.select(sql<string[]>`ARRAY(
        SELECT timeframe::text FROM aggregation_targets WHERE instrument_id=${job.instrument_id} AND enabled
      )`.as("targets"))).executeTakeFirstOrThrow();
      if(epoch.epoch!==job.source_epoch)throw new Error("Aggregation source epoch changed during publication");
      const liveTargets=epoch.targets;
      const closed=rows.filter((row)=>Number(row.end_time_unix)<=now);
      if(closed.length)await tx.insertInto("aggregated_candles").values(closed)
        .onConflict((oc)=>oc.columns(["instrument_id","timeframe","open_time_unix"]).doUpdateSet((eb)=>({
          end_time_unix:eb.ref("excluded.end_time_unix"),open:eb.ref("excluded.open"),high:eb.ref("excluded.high"),low:eb.ref("excluded.low"),
          close:eb.ref("excluded.close"),volume:eb.ref("excluded.volume"),quote_turnover:eb.ref("excluded.quote_turnover"),
          real_minutes:eb.ref("excluded.real_minutes"),expected_minutes:eb.ref("excluded.expected_minutes"),data_through_unix:eb.ref("excluded.data_through_unix"),
          max_minute_unix:eb.ref("excluded.max_minute_unix"),quality:eb.ref("excluded.quality"),provenance:eb.ref("excluded.provenance"),
          revision:sql`nextval('aggregation_generation_seq')`,computed_at:new Date(),
        })).where(sql<boolean>`(excluded.end_time_unix <= ${through}::bigint OR
          (aggregated_candles.real_minutes <= excluded.real_minutes AND
           coalesce((aggregated_candles.provenance->>'sourceThroughUnix')::bigint,0) <= ${through}::bigint))`)
        .where((eb)=>eb.or([
          sql<boolean>`aggregated_candles.end_time_unix <> excluded.end_time_unix`,
          sql<boolean>`aggregated_candles.real_minutes <> excluded.real_minutes`,
          sql<boolean>`aggregated_candles.expected_minutes <> excluded.expected_minutes`,
          sql<boolean>`aggregated_candles.data_through_unix is distinct from excluded.data_through_unix`,
          sql<boolean>`aggregated_candles.max_minute_unix is distinct from excluded.max_minute_unix`,
          sql<boolean>`aggregated_candles.quality is distinct from excluded.quality`,
          sql<boolean>`aggregated_candles.open is distinct from excluded.open`,
          sql<boolean>`aggregated_candles.high is distinct from excluded.high`,
          sql<boolean>`aggregated_candles.low is distinct from excluded.low`,
          sql<boolean>`aggregated_candles.close is distinct from excluded.close`,
          sql<boolean>`aggregated_candles.volume is distinct from excluded.volume`,
          sql<boolean>`aggregated_candles.quote_turnover is distinct from excluded.quote_turnover`,
          // A new job, fence or page end alone does not change a closed candle.
          sql<boolean>`(aggregated_candles.provenance - '{jobId,sourceGeneration,sourceThroughUnix}'::text[])
            is distinct from (excluded.provenance - '{jobId,sourceGeneration,sourceThroughUnix}'::text[])`,
        ]))).execute();
      let current=rows.filter((r)=>Number(r.end_time_unix)>now);
      if(liveTargets)current=current.filter(row=>liveTargets.includes(row.timeframe));
      else if(current.length && job.kind!=="history") {
        const enabled=await tx.selectFrom("aggregation_targets").select("timeframe").where("instrument_id","=",job.instrument_id)
          .where("enabled","=",true).execute();
        current=current.filter((row)=>enabled.some((target)=>target.timeframe===row.timeframe));
      }
      if(current.length)await tx.insertInto("aggregation_heads").values(current)
        .onConflict((oc)=>oc.columns(["instrument_id","timeframe"]).doUpdateSet((eb)=>({
          open_time_unix:eb.ref("excluded.open_time_unix"),end_time_unix:eb.ref("excluded.end_time_unix"),
          open:eb.ref("excluded.open"),high:eb.ref("excluded.high"),low:eb.ref("excluded.low"),close:eb.ref("excluded.close"),
          volume:eb.ref("excluded.volume"),quote_turnover:eb.ref("excluded.quote_turnover"),real_minutes:eb.ref("excluded.real_minutes"),
          expected_minutes:eb.ref("excluded.expected_minutes"),data_through_unix:eb.ref("excluded.data_through_unix"),
          max_minute_unix:eb.ref("excluded.max_minute_unix"),quality:eb.ref("excluded.quality"),provenance:eb.ref("excluded.provenance"),
          revision:sql`nextval('aggregation_generation_seq')`,computed_at:new Date(),
        })).where(sql<boolean>`aggregation_heads.open_time_unix < excluded.open_time_unix OR
          (aggregation_heads.open_time_unix = excluded.open_time_unix AND
           coalesce((aggregation_heads.provenance->>'sourceThroughUnix')::bigint,0)<=${through})`)).execute();
      if(job.kind==="live") {
        // Atomic rollover even with no new candle; don't let an expired mutable
        // head linger separately from the closed-by-time saved result.
        await tx.deleteFrom("aggregation_heads").where("instrument_id","=",job.instrument_id).where("timeframe","in",tfs)
          .where("end_time_unix","<=",String(through)).execute();
      }
      const done=finished&&job.kind!=="live";
      if(done&&job.kind==="repair"&&cp.ackFrom!==undefined&&cp.ackTo!==undefined)await sql`UPDATE aggregation_dirty
        SET spans=spans-int8multirange(int8range(${cp.ackFrom}::bigint,${cp.ackTo}::bigint,'[)')) WHERE instrument_id=${job.instrument_id}`.execute(tx);
      if(done) {
        await tx.deleteFrom("aggregation_fences").where("job_id","=",job.id).execute();
        await tx.updateTable("aggregation_jobs").set({status:"done",cursor_unix:String(through),checkpoint:{version:1,accumulators:{},
          ...(job.kind==="history"?{...(cp.historyFloors?{historyFloors:cp.historyFloors}:{}),historyReuseInitialized:cp.historyReuseInitialized??false,
            historyCoverage:{version:1 as const,throughUnix:through}}:{})},
          lease_token:null,lease_until:null,source_generation:generation,updated_at:new Date()}).where("id","=",job.id).execute();
        if(job.kind==="repair")await tx.deleteFrom("aggregation_jobs").where("id","=",job.id).execute();
      } else {
        const nextFrom=job.kind==="repair"?Number(job.effective_from_unix):Math.min(through,...Object.values(states.accumulators).map((a)=>a.openTimeUnix));
        if(job.kind==="live") {
          const notBefore=finished?new Date(Date.now()+(60-this.now()%60)*1000):new Date(0);
          // Both rows are locked above. RETURNING orders the writes before dirty cleanup.
          const result=await sql<{id:string}>`WITH moved AS (
            UPDATE aggregation_fences SET from_unix=${nextFrom},to_unix=${through}
            WHERE job_id=${job.id} RETURNING job_id
          ), queued AS (
            UPDATE aggregation_jobs SET status='queued',cursor_unix=${through},checkpoint=${states}::jsonb,
              lease_token=NULL,lease_until=NULL,error=${liveError},not_before=${notBefore},
              source_generation=${generation},updated_at=${new Date()}
            WHERE id=(SELECT job_id FROM moved) RETURNING id,instrument_id
          ), cleaned AS (
            DELETE FROM aggregation_dirty WHERE instrument_id=(SELECT instrument_id FROM queued)
              AND spans='{}'::int8multirange
          ) SELECT id FROM queued`.execute(tx);
          if(!result.rows.length)throw new OwnershipLost();
          return;
        }
        await tx.updateTable("aggregation_fences").set({from_unix:String(nextFrom),to_unix:String(job.kind==="repair"?Math.max(through,cp.ackTo??through):through)}).where("job_id","=",job.id).execute();
        await tx.updateTable("aggregation_jobs").set({status:"queued",cursor_unix:String(through),checkpoint:states,lease_token:null,lease_until:null,error:liveError,
          not_before:finished?new Date(Date.now()+(60-this.now()%60)*1000):new Date(0),source_generation:generation,updated_at:new Date()}).where("id","=",job.id).execute();
      }
      await sql`DELETE FROM aggregation_dirty WHERE instrument_id=${job.instrument_id} AND spans='{}'::int8multirange`.execute(tx);
    });
  }
  private async projections(job:Job, projections:AggregateProjection[], generation:string, through:number,markedByBucket:Map<string,number>) {
    if(!projections.length)return [];
    // At most (calendar bucket budget + one head) * number-of-timeframes
    // projections; merged marker intervals need no per-minute RAM set.
    const keys=projections.map((p,index)=>({index,lo:p.openTimeUnix,hi:Math.max(p.openTimeUnix,Math.min(p.endTimeUnix,through))}));
    // Merge once per bounded page, not once per bucket. PostgreSQL owns this
    // statement-scoped union; timestamp predicates retain the marker index.
    const quality=await sql<{index:number;no_trade_minutes:string;listed_at:Date|null;delisted_at:Date|null;status:string}>`WITH keys AS MATERIALIZED (
        SELECT * FROM jsonb_to_recordset(${JSON.stringify(keys)}::jsonb) k(index integer,lo bigint,hi bigint)
      ), marked AS MATERIALIZED (
        SELECT coalesce(range_agg(int8range(extract(epoch FROM g.from_ts)::bigint,extract(epoch FROM g.to_ts)::bigint+60,'[)')),
          '{}'::int8multirange) spans FROM gap_verifications g
        WHERE g.instrument_id=${job.instrument_id} AND g.kind='no_trade'
          AND g.from_ts<to_timestamp((SELECT max(hi) FROM keys))
          AND g.to_ts>to_timestamp((SELECT min(lo) FROM keys))-interval '60 seconds'
      ) SELECT k.index,
      (SELECT coalesce(sum((upper(r)-lower(r))/60),0)::text FROM unnest(
        marked.spans*int8multirange(int8range(k.lo,k.hi,'[)'))
      ) r) no_trade_minutes,i.listed_at,i.delisted_at,i.status
      FROM keys k CROSS JOIN marked CROSS JOIN instruments i WHERE i.id=${job.instrument_id}`.execute(this.db);
    const byIndex=new Map(quality.rows.map((q)=>[q.index,q]));
    return projections.map((p,index)=>{
      const q=byIndex.get(index);if(!q)throw new Error("Aggregation quality metadata missing");
      // Real-marker overlap was counted in the SAME ordered source pass and
      // checkpointed. A minute tick never rescans the month to classify quality.
      const noTrade=Math.max(0,Number(q.no_trade_minutes)-(markedByBucket.get(`${p.timeframe}:${p.openTimeUnix}`)??0));
      const lifecyclePartial=(q.listed_at!==null&&q.listed_at.getTime()/1000>p.openTimeUnix)||(q.delisted_at!==null&&q.delisted_at.getTime()/1000<p.endTimeUnix);
      const row: Omit<Selectable<AggregatedCandlesTable>,"computed_at"|"revision">={instrument_id:job.instrument_id,timeframe:p.timeframe,
        open_time_unix:String(p.openTimeUnix),end_time_unix:String(p.endTimeUnix),open:p.candle?.open??null,high:p.candle?.high??null,
        low:p.candle?.low??null,close:p.candle?.close??null,volume:p.candle?.volume??null,quote_turnover:p.candle?.quoteTurnover??null,
        real_minutes:p.observedMinutes,expected_minutes:p.expectedMinutes,data_through_unix:p.dataThroughUnix===null?null:String(p.dataThroughUnix),
        max_minute_unix:p.lastMinuteOpenTimeUnix===null?null:String(p.lastMinuteOpenTimeUnix),
        quality:{incompleteReasons:[...p.incompleteReasons,...(noTrade?["verified_no_trade"]:[]),...(lifecyclePartial?["instrument_lifecycle"]:[])],
          noTradeMinutes:noTrade,missingMinutes:Math.max(0,p.missingMinutes-noTrade),lifecyclePartial,instrumentStatus:q.status,
          evaluatedThroughUnix:Math.max(p.openTimeUnix,Math.min(p.endTimeUnix,through))},
        provenance:{version:1,normalizationVersion:1,source:"canonical_closed_1m",sourceEpoch:job.source_epoch,sourceGeneration:generation,
          sourceThroughUnix:through,highTimeUnix:p.highTimeUnix,lowTimeUnix:p.lowTimeUnix,jobId:job.id}};
      return row;
    });
  }
  private async reset(input:Job):Promise<void> {
    await this.db.transaction().execute(async(tx)=>{
      const job=await tx.selectFrom("aggregation_jobs").selectAll().where("id","=",input.id).forUpdate().executeTakeFirstOrThrow();
      if(job.status!=="running"||job.lease_token!==input.lease_token)return;
      const cp=checkpoint(job.checkpoint);
      // A changed repair-plan interval can invalidate the "already current"
      // TFs omitted by its selector. Replan all per-bucket needs; do not merely
      // restart the old subset and ACK their newly-dirty siblings away.
      if(job.kind==="repair"){await tx.deleteFrom("aggregation_jobs").where("id","=",job.id).execute();return;}
      const relevant=Object.values(cp.accumulators).filter((acc)=>job.timeframes.includes(acc.timeframe)).map((acc)=>acc.openTimeUnix);
      const floors=job.kind==="history"&&cp.historyReuseInitialized
        ?Object.entries(cp.historyFloors??{}).filter(([tf])=>job.timeframes.includes(tf)).map(([,floor])=>floor):[];
      const cursor=job.kind==="live"?Math.min(Number(job.cursor_unix),...Object.values(cp.accumulators).map((acc)=>acc.openTimeUnix))
        :floors.length?Math.min(...floors,...relevant):Math.min(Number(job.cursor_unix),...relevant);
      await tx.deleteFrom("aggregation_fences").where("job_id","=",job.id).execute();
      const live=cp.live?{...cp.live,phase:"catchup" as const,admitted:false,goalUnix:Math.floor(this.now()/60)*60}:undefined;
      await tx.updateTable("aggregation_jobs").set({status:"queued",cursor_unix:String(cursor),checkpoint:{...cp,accumulators:{},markedReal:{},...(live?{live}:{})},source_generation:null,
        lease_token:null,lease_until:null,not_before:new Date(0),updated_at:new Date()}).where("id","=",job.id).execute();
    });
  }
}
