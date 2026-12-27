import { randomUUID } from "node:crypto";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { sql, type CompiledQuery, type Kysely } from "kysely";
import { createDb } from "../../src/db/db.js";
import { createMigrator } from "../../src/db/migrator.js";
import type { MarketDataDB } from "../../src/db/schema.js";
import { ensureInstrument, ensureInstruments } from "../../src/storage/instruments.js";
import { insertCandles } from "../../src/storage/candles.js";
import { insertNoTradeVerification } from "../../src/storage/verifications.js";
import { AggregationWorker } from "../../src/aggregation/runtime.js";
import { TIMEFRAMES, bucketBounds } from "../../src/aggregation/model.js";
import { cancelAggregationJob, createAggregationJob, DEFAULT_AGGREGATION_LIMITS, getAggregationJob,
  liveProgress, readAggregateCandles } from "../../src/aggregation/storage.js";
import { setCollectionTarget, setCollectionTargets } from "../../src/ingest/continuous.js";

const url=process.env.AGGREGATION_TEST_DATABASE_URL;
const FROM=Date.UTC(2024,1,5)/1000; // Monday in leap February.
const at=(n:number)=>new Date((FROM+n*60)*1000);
const bar=(n:number,volume="0.1")=>({openTime:at(n),open:"1",high:"2",low:"0.5",close:"1.5",volume,quoteTurnover:"0.01"});
function deferred(){let resolve=()=>undefined as void;return {promise:new Promise<void>((r)=>{resolve=r;}),resolve:()=>resolve()};}

describe.skipIf(!url)("derived candles durable source pass",()=>{
  const schema=`aggregation_feature_${randomUUID().replaceAll("-","")}`;
  let root:Kysely<MarketDataDB>,db:Kysely<MarketDataDB>,id:number;
  let now=FROM+3600;
  const errors:unknown[]=[];
  const workers:AggregationWorker[]=[];
  const limits={...DEFAULT_AGGREGATION_LIMITS,pageSize:3,tickMs:1};
  const worker=(hooks:ConstructorParameters<typeof AggregationWorker>[4]={})=>{const value=new AggregationWorker(db,limits,()=>now,(e)=>errors.push(e),hooks);workers.push(value);return value;};
  beforeAll(async()=>{
    // Explicit opt-in variable only. Never load the normal .env database for
    // this suite; the schema is private even in the disposable parent-owned DB.
    root=createDb(url!);await sql`CREATE SCHEMA ${sql.id(schema)}`.execute(root);
    const scoped=new URL(url!);scoped.searchParams.set("options",`-c search_path=${schema}`);
    db=createDb(scoped.toString());
    const result=await createMigrator(db,schema).migrateToLatest();
    if(result.error)throw new Error("aggregate test migrations failed",{cause:result.error});
  });
  beforeEach(async()=>{now=FROM+3600;errors.length=0;id=await ensureInstrument(db,{exchangeCode:"bybit",category:"linear",symbol:`AGG${randomUUID().replaceAll("-","")}USDT`});});
  afterEach(async()=>{
    await Promise.all(workers.splice(0).map((value)=>value.stop()));
    if(await db.selectFrom("collection_targets").select("instrument_id").where("instrument_id","=",id).executeTakeFirst())await setCollectionTarget(db,id,false);
  });
  afterAll(async()=>{await db?.destroy();if(root){await sql`DROP SCHEMA ${sql.id(schema)} CASCADE`.execute(root);await root.destroy();}});
  async function history(tfs:typeof TIMEFRAMES[number][]= ["2m"],from=FROM,to=FROM+600){
    return createAggregationJob(db,{instrumentId:id,timeframes:tfs,fromUnix:from,toUnix:to,idempotencyKey:randomUUID()},limits);
  }
  async function finish(jobId:string,w=worker()){
    for(let n=0;n<200;n++){
      const job=await getAggregationJob(db,jobId);if(job.status==="done")break;
      if(job.status==="failed")throw new Error(job.error??"failed aggregate job");
      await w.pollOnce(1);
    }
    expect(errors).toEqual([]);expect((await getAggregationJob(db,jobId)).status).toBe("done");
  }
  const read=(tf:typeof TIMEFRAMES[number]="2m",includePartial=false)=>readAggregateCandles(db,{instrumentId:id,timeframe:tf,fromUnix:FROM,toUnix:FROM+3600,includePartial});
  async function settleLive(w=worker()) {
    for(let n=0;n<20;n++){
      const saved=await db.selectFrom("aggregation_jobs").select("checkpoint").where("instrument_id","=",id).where("kind","=","live").where("status","=","queued").executeTakeFirst();
      if(saved&&liveProgress(saved.checkpoint)?.phase==="fresh")return;
      await w.pollOnce(1);
    }
    throw new Error("Fixture did not reach a genuinely fresh live baseline");
  }

  it("runs idempotent bounded history, exact sums, resume, and raw revision independence",async()=>{
    await insertCandles(db,id,Array.from({length:10},(_,n)=>bar(n)));
    const rawBefore=await db.selectFrom("candle_insert_heads").selectAll().where("instrument_id","=",id).executeTakeFirstOrThrow();
    const input={instrumentId:id,timeframes:["2m","5m","10m"] as const,fromUnix:FROM,toUnix:FROM+600,idempotencyKey:randomUUID()};
    const job=await createAggregationJob(db,{...input,timeframes:[...input.timeframes]},limits);
    expect((await createAggregationJob(db,{...input,timeframes:[...input.timeframes]},limits)).id).toBe(job.id);
    await expect(createAggregationJob(db,{...input,timeframes:["2m"]},limits)).rejects.toMatchObject({code:"idempotency_conflict"});
    await worker().pollOnce(1);
    const checkpoint=await db.selectFrom("aggregation_jobs").selectAll().where("id","=",job.id).executeTakeFirstOrThrow();
    expect(Number(checkpoint.cursor_unix)).toBe(FROM+180);
    expect(checkpoint.checkpoint).toMatchObject({version:1,accumulators:{"5m":{observedMinutes:3}}});
    await finish(job.id,worker()); // New worker, same persisted checkpoint.
    expect((await read()).candles.map((c)=>c.candle?.volume)).toEqual(Array(5).fill("0.2"));
    expect((await read("10m")).candles[0]).toMatchObject({realComplete:true,dataThroughUnix:FROM+600,candle:{volume:"1",quoteTurnover:"0.1"}});
    expect(await db.selectFrom("candle_insert_heads").selectAll().where("instrument_id","=",id).executeTakeFirstOrThrow()).toEqual(rawBefore);
    expect(await db.selectFrom("aggregation_fences").selectAll().where("job_id","=",job.id).execute()).toHaveLength(0);
  });
  it("keeps closed revisions stable across jobs but republishes corrected source identity and extrema",async()=>{
    await insertCandles(db,id,[bar(0),bar(1)]);
    const rebuild=async()=>{
      await finish((await history(["2m"],FROM,FROM+120)).id);
      return db.selectFrom("aggregated_candles").select(["revision","computed_at","provenance"])
        .where("instrument_id","=",id).where("timeframe","=","2m").executeTakeFirstOrThrow();
    };
    const initial=await rebuild();
    expect(await rebuild()).toEqual(initial);
    await sql`UPDATE aggregated_candles SET provenance=provenance || '{"sourceEpoch":"previous"}'::jsonb
      WHERE instrument_id=${id} AND timeframe='2m'`.execute(db);
    const restored=await rebuild();
    expect(BigInt(restored.revision)).toBeGreaterThan(BigInt(initial.revision));
    const source=await db.selectFrom("candle_source_identity").select("epoch").where("id","=",1).executeTakeFirstOrThrow();
    expect(restored.provenance).toMatchObject({sourceEpoch:source.epoch});
    await sql`UPDATE aggregated_candles SET provenance=provenance - 'highTimeUnix'
      WHERE instrument_id=${id} AND timeframe='2m'`.execute(db);
    const repaired=await rebuild();
    expect(BigInt(repaired.revision)).toBeGreaterThan(BigInt(restored.revision));
    expect(repaired.provenance).toMatchObject({highTimeUnix:FROM});
    expect(await rebuild()).toEqual(repaired);
  });
  it("keeps partial and no-trade separate; real rows override overlapping marker unions",async()=>{
    await insertCandles(db,id,[bar(0),bar(3)]);
    await insertNoTradeVerification(db,{instrumentId:id,fromTs:at(1),toTs:at(3),source:"download"});
    await insertNoTradeVerification(db,{instrumentId:id,fromTs:at(2),toTs:at(4),source:"download"});
    const job=await history(["5m"],FROM,FROM+300);await finish(job.id);
    expect((await read("5m")).candles).toEqual([]);
    const p=(await read("5m",true)).candles[0]!;
    expect(p).toMatchObject({timeClosed:true,realComplete:false,realMinutes:2,expectedMinutes:5,dataThroughUnix:FROM+60,maxMinuteUnix:FROM+180,
      quality:{noTradeMinutes:3,missingMinutes:0},candle:{volume:"0.2"}});
  });
  it("materializes bounded page marker candidates once, preserving real-minute overlap accounting",async()=>{
    now=FROM+60_000;
    await insertCandles(db,id,Array.from({length:1000},(_,n)=>bar(n)));
    await sql`INSERT INTO gap_verifications(instrument_id,from_ts,to_ts,kind,source)
      SELECT ${id},to_timestamp(${FROM}-86400-n*60),to_timestamp(${FROM}-60),'no_trade','repair'
      FROM generate_series(1,300) n`.execute(db);
    for(const [from,to] of [[0,2],[0,2],[1,4]])await insertNoTradeVerification(db,{instrumentId:id,fromTs:at(from!),toTs:at(to!),source:"repair"});
    await sql`ANALYZE gap_verifications`.execute(db);
    const scoped=new URL(url!);scoped.searchParams.set("options",`-c search_path=${schema}`);
    const owned=createDb(scoped.toString(),{max:1,statementTimeoutMs:5000});
    let markedQuery:CompiledQuery|undefined;
    const tracked=owned.withPlugin({
      transformQuery(args){
        const query=owned.getExecutor().compileQuery(args.node,args.queryId);
        if(query.sql.includes("gap_verifications")&&query.sql.includes("FROM candidates g"))markedQuery=query;
        return args.node;
      },
      transformResult(args){return Promise.resolve(args.result);},
    });
    const w=new AggregationWorker(tracked,{...limits,pageSize:1000},()=>now,(error)=>errors.push(error));
    try {
      const job=await history(["5m"],FROM,now);
      await w.pollOnce(1);
      expect(errors).toEqual([]);expect((await getAggregationJob(db,job.id)).status).toBe("done");
      if(!markedQuery)throw new Error("Actual worker marker query was not observed");
      interface PlanNode {"Relation Name"?:string;"Actual Loops"?:number;Plans?:PlanNode[]}
      const explained=await owned.executeQuery<{"QUERY PLAN":{Plan:PlanNode}[]}>({...markedQuery,sql:`EXPLAIN (ANALYZE,FORMAT JSON) ${markedQuery.sql}`});
      const scans:PlanNode[]=[];
      const visit=(node:PlanNode)=>{if(node["Relation Name"]==="gap_verifications")scans.push(node);for(const child of node.Plans??[])visit(child);};
      visit(explained.rows[0]!["QUERY PLAN"][0]!.Plan);
      expect(scans).not.toHaveLength(0);
      // Assert work shape, not elapsed time: the legacy correlated query
      // executes the base relation 1000 times even on this small fixture.
      expect(scans.map((node)=>node["Actual Loops"])).toEqual([1]);
      const saved=await readAggregateCandles(db,{instrumentId:id,timeframe:"5m",fromUnix:FROM,toUnix:now});
      expect(saved.candles).toHaveLength(200);
      for(const candle of saved.candles)expect(candle).toMatchObject({realMinutes:5,realComplete:true,quality:{noTradeMinutes:0,missingMinutes:0},candle:{volume:"0.5"}});
    }finally{await w.stop();await owned.destroy();}
  });
  it("publishes no stale sum after a late insert behind a page cursor",async()=>{
    await insertCandles(db,id,[bar(0),bar(2),bar(3),bar(4)]);
    const job=await history(["5m"],FROM,FROM+300);const w=worker();await w.pollOnce(1);
    await insertCandles(db,id,[bar(1)]);
    await finish(job.id,w);
    expect((await read("5m")).candles[0]).toMatchObject({realMinutes:5,candle:{volume:"0.5"}});
  });
  it("fences all dependent days of a weekly/monthly accumulator, not only the triggering day",async()=>{
    now=FROM+3*86400;
    await insertCandles(db,id,[bar(0),bar(1),bar(1440),bar(2880)]);
    const job=await history(["1w","1M"],FROM,FROM+3*86400);
    let injected=false;
    const w=worker({afterRead:async()=>{if(!injected){injected=true;await insertCandles(db,id,[bar(60)]);}}});
    await finish(job.id,w);
    const rows=await db.selectFrom("aggregation_heads").selectAll().where("instrument_id","=",id).execute();
    expect(rows.map((r)=>r.real_minutes)).toEqual([5,5]);
  });
  it("ignores unrelated new live ranges rather than rejecting historical publication",async()=>{
    await insertCandles(db,id,[bar(0),bar(1)]);
    const job=await history(["2m"],FROM,FROM+120);let injected=false;
    await finish(job.id,worker({afterRead:async()=>{if(!injected){injected=true;await insertCandles(db,id,[bar(1440)]);}}}));
    expect((await read()).candles[0]?.realComplete).toBe(true);
  });
  it("registers source fences after an already-triggered uncommitted canonical insert",async()=>{
    const job=await history(["2m"],FROM,FROM+120);
    const inserted=deferred(),release=deferred();
    const raw=db.transaction().execute(async(tx)=>{await insertCandles(tx,id,[bar(0),bar(1)]);inserted.resolve();await release.promise;});
    await inserted.promise;
    let readStarted=false;
    const work=worker({afterRead:()=>{readStarted=true;return Promise.resolve();}}).pollOnce(1);
    await new Promise((r)=>setTimeout(r,30));expect(readStarted).toBe(false);
    release.resolve();await raw;await work;
    expect((await getAggregationJob(db,job.id)).status).toBe("done");
    expect((await read()).candles[0]?.candle?.volume).toBe("0.2");
  });
  it("rejects ABA fence recreation and performs bounded rebuild after lost metadata",async()=>{
    await insertCandles(db,id,[bar(0),bar(1),bar(2),bar(3),bar(4)]);
    const job=await history(["5m"],FROM,FROM+300);await worker().pollOnce(1);
    const old=await db.selectFrom("aggregation_fences").selectAll().where("job_id","=",job.id).executeTakeFirstOrThrow();
    await db.deleteFrom("aggregation_fences").where("job_id","=",job.id).execute();
    const replacement=await db.insertInto("aggregation_fences").values({job_id:job.id,instrument_id:id,from_unix:old.from_unix,to_unix:old.to_unix}).returningAll().executeTakeFirstOrThrow();
    expect(replacement.generation).not.toBe(old.generation);
    await finish(job.id);
    expect((await read("5m")).candles[0]?.candle?.volume).toBe("0.5");
  });
  it("cancelled ownership cannot publish a source read and leaves raw/results intact",async()=>{
    await insertCandles(db,id,[bar(0),bar(1)]);const job=await history(["2m"],FROM,FROM+120);
    await worker({afterRead:async()=>{await cancelAggregationJob(db,job.id);}}).pollOnce(1);
    expect((await getAggregationJob(db,job.id)).status).toBe("cancelled");
    expect((await read()).candles).toEqual([]);expect(errors).toEqual([]);
    expect(await db.selectFrom("candles").selectAll().where("instrument_id","=",id).execute()).toHaveLength(2);
  });
  it("persists live heads, advances once per new minute, rolls over without next candle and follows raw disable",async()=>{
    now=FROM+60;await insertCandles(db,id,[bar(0)]);
    await setCollectionTarget(db,id,true);
    await worker().pollOnce(1);
    let heads=await db.selectFrom("aggregation_heads").selectAll().where("instrument_id","=",id).execute();
    expect(heads.find((head)=>head.timeframe==="2m")).toMatchObject({real_minutes:1,volume:"0.1"});
    now=FROM+120;await worker().pollOnce(1);
    expect((await read("2m")).candles).toEqual([]);
    expect((await read("2m",true)).candles[0]).toMatchObject({timeClosed:true,realComplete:false,candle:{volume:"0.1"}});
    heads=await db.selectFrom("aggregation_heads").selectAll().where("instrument_id","=",id).execute();
    expect(heads.find((head)=>head.timeframe==="2m")).toMatchObject({open_time_unix:String(FROM+120),real_minutes:0,open:null});
    await setCollectionTarget(db,id,false);
    expect((await readAggregateCandles(db,{instrumentId:id,timeframe:"2m",fromUnix:FROM,toUnix:FROM+600,includeCurrent:true})).heads[0]?.stale).toBe(true);
    expect(await db.selectFrom("collection_targets").select("enabled").where("instrument_id","=",id).executeTakeFirstOrThrow()).toEqual({enabled:false});
  });
  it("repairs already-published buckets from durable dirty work without double sums",async()=>{
    await insertCandles(db,id,[bar(0),bar(3)]);const job=await history(["2m"],FROM,FROM+240);await finish(job.id);
    await insertCandles(db,id,[bar(1),bar(2)]);const w=worker();
    for(let n=0;n<10;n++)await w.pollOnce(5);
    expect(errors).toEqual([]);
    expect((await read()).candles.map((r)=>r.candle?.volume)).toEqual(["0.2","0.2"]);
    const unchanged=await db.selectFrom("aggregation_dirty").selectAll().where("instrument_id","=",id).execute();expect(unchanged).toHaveLength(0);
  });
  it("keeps dirty ranges bounded and preserves late work after raw journal pruning",async()=>{
    const job=await history(["2m"],FROM,FROM+120);await finish(job.id);
    for(let n=0;n<70;n++)await insertCandles(db,id,[bar(n*3)]);
    const dirty=await sql<{count:string;bytes:string}>`SELECT (SELECT count(*)::text FROM unnest(spans)) count,pg_column_size(spans)::text bytes
      FROM aggregation_dirty WHERE instrument_id=${id}`.execute(db);
    expect(Number(dirty.rows[0]!.count)).toBeLessThanOrEqual(64);expect(Number(dirty.rows[0]!.bytes)).toBeLessThan(16384);
    await db.deleteFrom("candle_insert_journal").where("instrument_id","=",id).execute();
    expect(await db.selectFrom("aggregation_dirty").selectAll().where("instrument_id","=",id).execute()).toHaveLength(1);
  });
  it("preserves source cutoff and rejects mutable partial-head historical lookahead",async()=>{
    await insertCandles(db,id,[bar(0),bar(1),bar(2),bar(3)]);const job=await history(["2m"],FROM,FROM+240);await finish(job.id);
    const result=await readAggregateCandles(db,{instrumentId:id,timeframe:"2m",fromUnix:FROM,toUnix:FROM+240,cutoffUnix:FROM+120});
    expect(result.candles).toHaveLength(1);
    await expect(readAggregateCandles(db,{instrumentId:id,timeframe:"1d",fromUnix:FROM,toUnix:FROM+86400,cutoffUnix:FROM+43200,includeCurrent:true})).rejects.toMatchObject({code:"cutoff_requires_raw_snapshot"});
  });
  it("aligns every requested effective bucket without running 11 source histories",async()=>{
    await insertCandles(db,id,[bar(0)]);const job=await history([...TIMEFRAMES],FROM+60,FROM+120);
    expect(job.timeframes).toHaveLength(11);
    expect(job.effectiveFromUnix).toBe(bucketBounds("1M",FROM).openTimeUnix);
    expect(job.effectiveToUnix).toBe(bucketBounds("1M",FROM).endTimeUnix);
    await finish(job.id);
    expect(errors).toEqual([]);
  });
  it("streams a saved monthly prefix forward without rebuilding it each minute; repairs a late prefix from zero",async()=>{
    now=FROM+180;await insertCandles(db,id,[bar(0),bar(2)]);
    await setCollectionTarget(db,id,true);
    const w=worker();await settleLive(w);
    let live=await db.selectFrom("aggregation_jobs").selectAll().where("instrument_id","=",id).where("kind","=","live").where("status","=","queued").executeTakeFirstOrThrow();
    const generation=live.source_generation;
    expect(live.checkpoint).toMatchObject({accumulators:{"1M":{observedMinutes:2}}});
    now=FROM+240;await insertCandles(db,id,[bar(3)]);
    await db.updateTable("aggregation_jobs").set({not_before:new Date(0)}).where("id","=",live.id).execute();
    const readCursors:number[]=[];
    await worker({afterRead:(j)=>{readCursors.push(Number(j.cursor_unix));return Promise.resolve();}}).pollOnce(1);
    live=await db.selectFrom("aggregation_jobs").selectAll().where("id","=",live.id).executeTakeFirstOrThrow();
    expect(readCursors).toEqual([FROM+180]);expect(live.source_generation).toBe(generation);
    expect(live.checkpoint).toMatchObject({accumulators:{"1M":{observedMinutes:3}}});
    await insertCandles(db,id,[bar(1)]);
    await db.updateTable("aggregation_jobs").set({not_before:new Date(0)}).where("id","=",live.id).execute();
    await w.pollOnce(1); // detects invalidated prefix and persists restart.
    expect((await db.selectFrom("aggregation_jobs").selectAll().where("id","=",live.id).executeTakeFirstOrThrow()).source_generation).toBeNull();
    await w.pollOnce(2);
    expect((await db.selectFrom("aggregation_heads").selectAll().where("instrument_id","=",id).where("timeframe","=","1M").executeTakeFirstOrThrow())).toMatchObject({real_minutes:4,volume:"0.4"});
    await setCollectionTarget(db,id,false);
  });
  it("updates coverage/lifecycle without revising canonical raw history",async()=>{
    await insertCandles(db,id,[bar(0),bar(3)]);const job=await history(["5m"],FROM,FROM+300);await finish(job.id);
    await worker().pollOnce(3); // Clear the already-consumed initial dirty range.
    const revision=await db.selectFrom("candle_insert_heads").select("revision").where("instrument_id","=",id).executeTakeFirstOrThrow();
    await insertNoTradeVerification(db,{instrumentId:id,fromTs:at(1),toTs:at(4),source:"repair"});
    await db.updateTable("instruments").set({listed_at:at(1)}).where("id","=",id).execute();
    const w=worker();for(let n=0;n<5;n++)await w.pollOnce(5);
    expect((await read("5m",true)).candles[0]).toMatchObject({quality:{noTradeMinutes:3,lifecyclePartial:true,missingMinutes:0}});
    expect(await db.selectFrom("candle_insert_heads").select("revision").where("instrument_id","=",id).executeTakeFirstOrThrow()).toEqual(revision);
  });
  it("repair ACK retains earlier pages' dependency fences until final publication",async()=>{
    await insertCandles(db,id,[0,3,4,5,7,9].map((n)=>bar(n)));const job=await history(["2m"],FROM,FROM+600);await finish(job.id);
    await worker().pollOnce(3);
    await insertCandles(db,id,[bar(2),bar(8)]);
    let injected=false;
    const w=worker({afterRead:async(j)=>{if(j.kind==="repair"&&Number(j.cursor_unix)>=FROM+540&&!injected){injected=true;await insertCandles(db,id,[bar(6)]);}}});
    for(let n=0;n<10;n++)await w.pollOnce(5);
    expect(injected).toBe(true);expect(errors).toEqual([]);
    expect((await read()).candles.find((r)=>r.openTimeUnix===FROM+360)).toMatchObject({realMinutes:2,candle:{volume:"0.2"}});
    expect(await db.selectFrom("aggregation_dirty").selectAll().where("instrument_id","=",id).execute()).toHaveLength(0);
  });
  it("rejects a frozen pagination token after repair rather than silently returning fewer changed rows",async()=>{
    await insertCandles(db,id,[bar(0),bar(3)]);const job=await history(["2m"],FROM,FROM+240);await finish(job.id);
    const first=await readAggregateCandles(db,{instrumentId:id,timeframe:"2m",fromUnix:FROM,toUnix:FROM+240,limit:1,includePartial:true});
    expect(first.nextCursorUnix).toBe(FROM);
    await insertCandles(db,id,[bar(1)]);for(let n=0;n<5;n++)await worker().pollOnce(5);
    await expect(readAggregateCandles(db,{instrumentId:id,timeframe:"2m",fromUnix:FROM,toUnix:FROM+240,afterUnix:first.nextCursorUnix!,snapshot:first.snapshot,includePartial:true}))
      .rejects.toMatchObject({code:"aggregate_snapshot_changed",statusCode:409});
  });
  it("identical/conflicting raw duplicates do not create dirty work or mutate saved aggregates",async()=>{
    await insertCandles(db,id,[bar(0),bar(1)]);const job=await history(["2m"],FROM,FROM+120);await finish(job.id);await worker().pollOnce(2);
    const before=(await read()).candles;
    await insertCandles(db,id,[bar(0),bar(0,"999")]);
    expect(await db.selectFrom("aggregation_dirty").selectAll().where("instrument_id","=",id).execute()).toHaveLength(0);
    expect((await read()).candles.map((row)=>({...row,materializationAgeSeconds:0})))
      .toEqual(before.map((row)=>({...row,materializationAgeSeconds:0})));
  });
  it("lost/replaced ownership cannot overwrite the newer owner after a lease expires",async()=>{
    await insertCandles(db,id,[bar(0),bar(1)]);const job=await history(["2m"],FROM,FROM+120);
    let replaced=false;
    await worker({afterRead:async(j)=>{if(!replaced){replaced=true;await db.updateTable("aggregation_jobs").set({lease_until:new Date(0)}).where("id","=",j.id).execute();await worker().pollOnce(1);}}}).pollOnce(1);
    expect((await getAggregationJob(db,job.id)).status).toBe("done");expect(errors).toEqual([]);
    expect((await read()).candles[0]?.candle?.volume).toBe("0.2");
  });
  it("honors fresh backpressure and raw disk reserve without deleting or failing admitted work",async()=>{
    await insertCandles(db,id,[bar(0),bar(1)]);const job=await history(["2m"],FROM,FROM+120);
    await worker({canRunHistory:()=>false}).pollOnce(2);
    expect(await getAggregationJob(db,job.id)).toMatchObject({status:"queued",error:"waiting_raw_reserve_or_fresh_backpressure"});
    expect((await read()).candles).toEqual([]);await finish(job.id);
    await expect(createAggregationJob(db,{instrumentId:id,timeframes:["2m"],fromUnix:FROM,toUnix:FROM+120,idempotencyKey:randomUUID()},
      {...limits,maxDatabaseBytes:1,rawReserveBytes:1})).rejects.toMatchObject({code:"aggregation_capacity"});
  });
  it("makes empty bucket coverage explicit without creating a fictitious zero OHLCV",async()=>{
    const job=await history(["5m"],FROM,FROM+300);await finish(job.id);
    const page=await read("5m",true);expect(page.candles).toEqual([]);
    const coverage=await readAggregateCandles(db,{instrumentId:id,timeframe:"5m",fromUnix:FROM,toUnix:FROM+300,includePartial:true,includeEmptyCoverage:true});
    expect(coverage.candles[0]).toMatchObject({candle:null,realMinutes:0,expectedMinutes:5,dataThroughUnix:null,quality:{incompleteReasons:["no_real_minutes"]}});
    expect((await readAggregateCandles(db,{instrumentId:id,timeframe:"5m",fromUnix:FROM,toUnix:FROM+300,includeEmptyCoverage:true})).candles).toEqual([]);
  });
  it("accepts the last source close arriving after time rollover without regressing or failing the new head",async()=>{
    now=FROM+60;await insertCandles(db,id,[bar(0)]);
    await setCollectionTarget(db,id,true);
    await worker().pollOnce(1);
    now=FROM+120;
    await db.updateTable("aggregation_jobs").set({not_before:new Date(0)}).where("instrument_id","=",id).where("kind","=","live").execute();
    await worker().pollOnce(1);
    await insertCandles(db,id,[bar(1)]);
    await db.updateTable("aggregation_jobs").set({not_before:new Date(0)}).where("instrument_id","=",id).where("kind","=","live").execute();
    const w=worker();for(let n=0;n<5;n++)await w.pollOnce(5);
    expect(errors).toEqual([]);
    expect((await read()).candles[0]).toMatchObject({realComplete:true,candle:{volume:"0.2"}});
    const heads=await db.selectFrom("aggregation_heads").selectAll().where("instrument_id","=",id).execute();
    expect(heads.find((h)=>h.timeframe==="2m")).toMatchObject({open_time_unix:String(FROM+120),real_minutes:0});
    expect(heads.find((h)=>h.timeframe==="1M")).toMatchObject({real_minutes:2,volume:"0.2"});
    await setCollectionTarget(db,id,false);
  });
  it("live targets do not exhaust the explicit history queue or supply negative disk reservations",async()=>{
    const suffix=randomUUID().replaceAll("-","");
    const instruments=await ensureInstruments(db,{exchangeCode:"bybit",category:"linear"},Array.from({length:101},(_,n)=>`AGGBUDGET${suffix}${n}USDT`));
    const epoch=await db.selectFrom("candle_source_identity").select("epoch").where("id","=",1).executeTakeFirstOrThrow();
    try {
      await db.insertInto("aggregation_jobs").values(instruments.map((instrument)=>({id:randomUUID(),instrument_id:instrument.id,kind:"live" as const,
        request_hash:"fixture-budget-live",idempotency_key:null,timeframes:["2m"],from_unix:String(FROM),to_unix:String(FROM+120),effective_from_unix:String(FROM),
        effective_to_unix:String(FROM+120),cursor_unix:String(FROM+100*86400),source_epoch:epoch.epoch,source_generation:null,lease_token:null,lease_until:null,error:null}))).execute();
      const admitted=await history(["2m"],FROM,FROM+120);expect(admitted.status).toBe("queued");await cancelAggregationJob(db,admitted.id);
      const bytes=await sql<{bytes:string}>`SELECT pg_database_size(current_database())::text bytes`.execute(db);
      await expect(createAggregationJob(db,{instrumentId:id,timeframes:["2m"],fromUnix:FROM,toUnix:FROM+120,idempotencyKey:randomUUID()},
        {...limits,maxDatabaseBytes:Number(bytes.rows[0]!.bytes)+limits.rawReserveBytes-1})).rejects.toMatchObject({code:"aggregation_capacity"});
    } finally {
      await db.deleteFrom("aggregation_jobs").where("request_hash","=","fixture-budget-live").execute();
      await db.deleteFrom("instruments").where("id","in",instruments.map((i)=>i.id)).execute();
    }
  });
  it("gives admitted history a bounded turn during a large live catch-up",async()=>{
    const suffix=randomUUID().replaceAll("-","");
    const instruments=await ensureInstruments(db,{exchangeCode:"bybit",category:"linear"},Array.from({length:9},(_,n)=>`AGGFAIR${suffix}${n}USDT`));
    await insertCandles(db,id,[bar(0),bar(1)]);const job=await history(["2m"],FROM,FROM+120);
    const targets=instruments.map((i)=>({instrumentId:i.id,timeframe:"1M" as const,enabled:true}));
    try {
      await setCollectionTargets(db,targets.map((target)=>target.instrumentId),true);
      await worker().pollOnce(9);
      expect((await getAggregationJob(db,job.id)).status).toBe("done");expect(errors).toEqual([]);
      expect((await read()).candles[0]?.candle?.volume).toBe("0.2");
    } finally {await setCollectionTargets(db,targets.map((target)=>target.instrumentId),false);}
  });
  it("keeps unfinished closed accumulators checkpoint-only instead of overwriting a complete bucket",async()=>{
    await insertCandles(db,id,Array.from({length:10},(_,n)=>bar(n)));
    const first=await history(["10m"],FROM,FROM+600);await finish(first.id);
    const baseline=(await read("10m")).candles[0]!;
    const second=await history(["10m"],FROM,FROM+600);await worker().pollOnce(1);
    // Read-time age advances even when the saved result stays unchanged.
    const actual=(await read("10m")).candles[0]!;
    expect({...actual,materializationAgeSeconds:0}).toEqual({...baseline,materializationAgeSeconds:0});
    await cancelAggregationJob(db,second.id);
    expect((await read("10m")).candles[0]).toMatchObject({realComplete:true,realMinutes:10,candle:{volume:"1"}});
  });
  it("repairs a newly filled entirely empty interior bucket from durable traversed-range relevance",async()=>{
    await insertCandles(db,id,[bar(0),bar(9)]);const job=await history(["2m"],FROM,FROM+600);await finish(job.id);
    expect((await read("2m",true)).candles.map((c)=>c.openTimeUnix)).not.toContain(FROM+240);
    await insertCandles(db,id,[bar(4),bar(5)]);
    const w=worker();for(let n=0;n<5;n++)await w.pollOnce(5);
    expect(errors).toEqual([]);
    expect((await read()).candles.find((c)=>c.openTimeUnix===FROM+240)).toMatchObject({realComplete:true,candle:{volume:"0.2"}});
  });
  it("re-enabling live safely rebuilds and catches up every saved disabled bucket",async()=>{
    now=FROM+60;await insertCandles(db,id,[bar(0)]);
    await setCollectionTarget(db,id,true);await worker().pollOnce(1);
    await setCollectionTarget(db,id,false);
    now=FROM+420;await insertCandles(db,id,[1,2,3,4,5].map((n)=>bar(n)));
    await setCollectionTarget(db,id,true);
    const w=worker();for(let n=0;n<5;n++)await w.pollOnce(5);
    expect(errors).toEqual([]);
    expect((await read()).candles.filter((c)=>c.openTimeUnix<FROM+360).map((c)=>[c.openTimeUnix,c.candle?.volume]))
      .toEqual([[FROM,"0.2"],[FROM+120,"0.2"],[FROM+240,"0.2"]]);
    await setCollectionTarget(db,id,false);
  });
  it("fails closed for source mutations outside the supported READ COMMITTED posture",async()=>{
    await expect(db.transaction().setIsolationLevel("repeatable read").execute((tx)=>insertCandles(tx,id,[bar(0)])))
      .rejects.toThrow("aggregation source mutations require READ COMMITTED isolation");
    expect(await db.selectFrom("candles").selectAll().where("instrument_id","=",id).execute()).toHaveLength(0);
    expect((await db.selectFrom("candle_insert_heads").select("revision").where("instrument_id","=",id).executeTakeFirstOrThrow()).revision).toBe("0");
  });
  it("fences only the bounded page and retained prefix, not an unrelated unread month tail",async()=>{
    now=bucketBounds("1M",FROM).endTimeUnix;await insertCandles(db,id,Array.from({length:10},(_,n)=>bar(n)));
    const job=await history(["1M"],FROM,FROM+60);let injected=false;
    const w=worker({afterRead:async()=>{if(!injected){injected=true;await insertCandles(db,id,[bar(60)]);}}});
    await w.pollOnce(1);
    const state=await db.selectFrom("aggregation_jobs").selectAll().where("id","=",job.id).executeTakeFirstOrThrow();
    expect(Number(state.cursor_unix)).toBe(FROM+180);expect(state.source_generation).not.toBeNull();
    expect(state.checkpoint).toMatchObject({accumulators:{"1M":{observedMinutes:3}}});
    await finish(job.id,w);
    expect((await db.selectFrom("aggregated_candles").selectAll().where("instrument_id","=",id).executeTakeFirstOrThrow()).volume).toBe("1.1");
  });
  it("does not launch a monthly repair after ordinary appended minutes were incorporated by the live head",async()=>{
    now=FROM+120;await insertCandles(db,id,[bar(0),bar(1)]);
    await setCollectionTarget(db,id,true);
    try {
      await settleLive();
      const repairs:string[][]=[];
      const w=worker({afterRead:(job)=>{if(job.kind==="repair")repairs.push(job.timeframes);return Promise.resolve();}});
      for(let minute=2;minute<5;minute++) {
        now=FROM+(minute+1)*60;await insertCandles(db,id,[bar(minute)]);
        await w.pollOnce(20);
      }
      expect(repairs).toEqual([]);expect(errors).toEqual([]);
      expect(await db.selectFrom("aggregation_dirty").selectAll().where("instrument_id","=",id).execute()).toHaveLength(0);
      expect(await db.selectFrom("aggregation_heads").selectAll().where("instrument_id","=",id).where("timeframe","=","1M").executeTakeFirstOrThrow()).toMatchObject({real_minutes:5,volume:"0.5"});
    } finally {await setCollectionTarget(db,id,false);}
  });
  it("a fresh monthly head does not mask a missing owned 2m bucket or join its repair",async()=>{
    now=FROM+600;await insertCandles(db,id,[bar(0),bar(9)]);
    const job=await history(["2m"],FROM,FROM+600);await finish(job.id);
    await setCollectionTarget(db,id,true);
    try {
      await settleLive();await insertCandles(db,id,[bar(4),bar(5)]);
      const repairs:string[][]=[];
      const w=worker({afterRead:(j)=>{if(j.kind==="repair")repairs.push(j.timeframes);return Promise.resolve();}});
      for(let n=0;n<5;n++)await w.pollOnce(20);
      expect(repairs.length).toBeGreaterThan(0);expect(repairs.every((tfs)=>tfs.length===1&&tfs[0]==="2m")).toBe(true);
      expect((await read()).candles.find((c)=>c.openTimeUnix===FROM+240)).toMatchObject({realComplete:true,candle:{volume:"0.2"}});
      expect(errors).toEqual([]);
    } finally {await setCollectionTarget(db,id,false);}
  });
  it("replans omitted current TFs when another source change occurs inside a selected repair's ACK interval",async()=>{
    now=FROM+600;await insertCandles(db,id,[bar(0),bar(9)]);
    const job=await history(["2m"],FROM,FROM+600);await finish(job.id);
    await setCollectionTarget(db,id,true);
    try {
      await settleLive();await insertCandles(db,id,[bar(4),bar(7)]);
      let injected=false;
      const w=worker({afterRead:async(j)=>{if(j.kind==="repair"&&!injected){injected=true;await insertCandles(db,id,[bar(5)]);}}});
      for(let n=0;n<5;n++)await w.pollOnce(20);
      expect(injected).toBe(true);expect(errors).toEqual([]);
      expect((await read()).candles.find((c)=>c.openTimeUnix===FROM+240)).toMatchObject({realComplete:true,candle:{volume:"0.2"}});
      expect(await db.selectFrom("aggregation_heads").selectAll().where("instrument_id","=",id).where("timeframe","=","1M").executeTakeFirstOrThrow())
        .toMatchObject({real_minutes:5,volume:"0.5"});
      expect(await db.selectFrom("aggregation_dirty").selectAll().where("instrument_id","=",id).execute()).toHaveLength(0);
    } finally {await setCollectionTarget(db,id,false);}
  });
  it("reuses a completed prefix, preserves closed buckets, and chains optimized donors",async()=>{
    await insertCandles(db,id,Array.from({length:12},(_,n)=>bar(n)));
    const first=await history(["2m"],FROM,FROM+600);await finish(first.id);
    const savedBefore=await db.selectFrom("aggregated_candles").select(["open_time_unix","revision","computed_at"])
      .where("instrument_id","=",id).where("timeframe","=","2m").where("open_time_unix","<",String(FROM+480)).orderBy("open_time_unix").execute();
    const second=await history(["2m"],FROM,FROM+1200),reads:number[]=[];
    await finish(second.id,worker({afterRead:(job)=>{if(job.id===second.id)reads.push(Number(job.cursor_unix));return Promise.resolve();}}));
    expect(reads[0]).toBe(FROM+480);
    expect(reads.every((cursor)=>cursor>=FROM+480)).toBe(true);
    expect(await db.selectFrom("aggregated_candles").select(["open_time_unix","revision","computed_at"])
      .where("instrument_id","=",id).where("timeframe","=","2m").where("open_time_unix","<",String(FROM+480)).orderBy("open_time_unix").execute()).toEqual(savedBefore);
    expect((await read()).candles.filter((row)=>row.openTimeUnix<FROM+600).map((row)=>row.candle?.volume)).toEqual(Array(5).fill("0.2"));
    const done=await db.selectFrom("aggregation_jobs").select("checkpoint").where("id","=",second.id).executeTakeFirstOrThrow();
    expect(done.checkpoint).toMatchObject({historyReuseInitialized:true,historyFloors:{"2m":FROM+480},historyCoverage:{version:1,throughUnix:FROM+1200}});
    const third=await history(["2m"],FROM,FROM+1800),chained:number[]=[];
    await finish(third.id,worker({afterRead:(job)=>{if(job.id===third.id)chained.push(Number(job.cursor_unix));return Promise.resolve();}}));
    expect(chained[0]).toBe(FROM+1080);
  });
  it("rebuilds weekly/monthly boundaries from raw with full-scan numeric equivalence",async()=>{
    now=bucketBounds("1M",FROM).endTimeUnix;
    await insertCandles(db,id,[0,1,1440,2880,10080,10081].map((n)=>bar(n)));
    const donor=await history(["1w","1M"],FROM,FROM+3*86400);await finish(donor.id);
    const reused=await history(["1w","1M"],FROM,FROM+8*86400),reads:number[]=[];
    await finish(reused.id,worker({afterRead:(job)=>{if(job.id===reused.id)reads.push(Number(job.cursor_unix));return Promise.resolve();}}));
    expect(reads[0]).toBe(bucketBounds("1M",FROM).openTimeUnix);
    const initialized=await db.selectFrom("aggregation_jobs").select("checkpoint").where("id","=",reused.id).executeTakeFirstOrThrow();
    expect(initialized.checkpoint).toMatchObject({historyFloors:{"1w":bucketBounds("1w",FROM).openTimeUnix,"1M":bucketBounds("1M",FROM).openTimeUnix}});
    const fields=["timeframe","open_time_unix","end_time_unix","open","high","low","close","volume","quote_turnover","real_minutes","expected_minutes","data_through_unix","max_minute_unix"] as const;
    const expected=await db.selectFrom("aggregated_candles").select(fields).where("instrument_id","=",id).orderBy("timeframe").execute();
    const control=await history(["1w","1M"],FROM,FROM+8*86400);
    await db.updateTable("aggregation_jobs").set({checkpoint:{version:1,accumulators:{},historyReuseInitialized:true}}).where("id","=",control.id).execute();
    await finish(control.id);
    expect(await db.selectFrom("aggregated_candles").select(fields).where("instrument_id","=",id).orderBy("timeframe").execute()).toEqual(expected);
    expect(expected.find((row)=>row.timeframe==="1M")).toMatchObject({real_minutes:6,volume:"0.6"});
  });
  it("falls back to a full scan when dirty work overlaps the trusted prefix",async()=>{
    await insertCandles(db,id,[bar(0),bar(3)]);
    const donor=await history(["2m"],FROM,FROM+240);await finish(donor.id);
    await insertCandles(db,id,[bar(1)]);
    const reused=await history(["2m"],FROM,FROM+240),reads:number[]=[];
    await finish(reused.id,worker({afterRead:(job)=>{if(job.id===reused.id)reads.push(Number(job.cursor_unix));return Promise.resolve();}}));
    expect(reads[0]).toBe(FROM);
    expect((await read("2m",true)).candles.find((row)=>row.openTimeUnix===FROM)).toMatchObject({realMinutes:2,candle:{volume:"0.2"}});
    const saved=await db.selectFrom("aggregation_jobs").select("checkpoint").where("id","=",reused.id).executeTakeFirstOrThrow();
    expect(saved.checkpoint).toMatchObject({historyReuseInitialized:true});
    expect(saved.checkpoint).not.toHaveProperty("historyFloors");
  });
  it("does not reinitialize a partial legacy queued job during hot deploy",async()=>{
    await insertCandles(db,id,Array.from({length:12},(_,n)=>bar(n)));
    const donor=await history(["2m"],FROM,FROM+600);await finish(donor.id);
    const partial=await history(["2m","5m"],FROM,FROM+1200);await worker().pollOnce(1);
    const saved=await db.selectFrom("aggregation_jobs").selectAll().where("id","=",partial.id).executeTakeFirstOrThrow();
    const legacy=saved.checkpoint as Record<string,unknown>;
    delete legacy.historyFloors;delete legacy.historyReuseInitialized;delete legacy.historyCoverage;
    await db.updateTable("aggregation_jobs").set({checkpoint:legacy}).where("id","=",partial.id).execute();
    const reads:number[]=[];
    await worker({afterRead:(job)=>{if(job.id===partial.id)reads.push(Number(job.cursor_unix));return Promise.resolve();}}).pollOnce(1);
    expect(reads[0]).toBe(Number(saved.cursor_unix));
    const continued=await db.selectFrom("aggregation_jobs").select("checkpoint").where("id","=",partial.id).executeTakeFirstOrThrow();
    expect(continued.checkpoint).not.toHaveProperty("historyReuseInitialized");
    expect(continued.checkpoint).not.toHaveProperty("historyFloors");
  });
  it("resets a reused page to persisted floors and finishes with a new worker",async()=>{
    await insertCandles(db,id,[0,1,2,3,4,5,6,7,9].map((n)=>bar(n)));
    const donor=await history(["2m"],FROM,FROM+600);await finish(donor.id);
    const reused=await history(["2m"],FROM,FROM+1200);let injected=false;
    await worker({afterRead:async(job)=>{if(job.id===reused.id&&!injected){injected=true;await insertCandles(db,id,[bar(8)]);}}}).pollOnce(1);
    expect(injected).toBe(true);
    const reset=await db.selectFrom("aggregation_jobs").selectAll().where("id","=",reused.id).executeTakeFirstOrThrow();
    expect(reset).toMatchObject({status:"queued",cursor_unix:String(FROM+480),source_generation:null});
    expect(reset.checkpoint).toMatchObject({historyReuseInitialized:true,historyFloors:{"2m":FROM+480},accumulators:{}});
    const reads:number[]=[];
    await finish(reused.id,worker({afterRead:(job)=>{if(job.id===reused.id)reads.push(Number(job.cursor_unix));return Promise.resolve();}}));
    expect(reads[0]).toBe(FROM+480);
    expect((await read("2m",true)).candles.find((row)=>row.openTimeUnix===FROM+480)).toMatchObject({realMinutes:2,candle:{volume:"0.2"}});
  });
  it("rejects no-overlap, incompatible, and malformed reuse candidates",async()=>{
    await insertCandles(db,id,Array.from({length:12},(_,n)=>bar(n)));
    const donor=await history(["2m"],FROM,FROM+600);await finish(donor.id);
    const incompatible=await history(["2m","5m"],FROM,FROM+1200),fullReads:number[]=[];
    await finish(incompatible.id,worker({afterRead:(job)=>{if(job.id===incompatible.id)fullReads.push(Number(job.cursor_unix));return Promise.resolve();}}));
    expect(fullReads[0]).toBe(FROM);
    await db.updateTable("aggregation_jobs").set({checkpoint:{version:1,accumulators:{},historyReuseInitialized:true,historyCoverage:{version:1,throughUnix:"invalid"}}})
      .where("instrument_id","=",id).execute();
    const malformed=await history(["2m"],FROM,FROM+1200),malformedReads:number[]=[];
    await finish(malformed.id,worker({afterRead:(job)=>{if(job.id===malformed.id)malformedReads.push(Number(job.cursor_unix));return Promise.resolve();}}));
    expect(malformedReads[0]).toBe(FROM);
  });
  it("keeps the original scan when a donor has no overlapping coverage",async()=>{
    await insertCandles(db,id,Array.from({length:12},(_,n)=>bar(n)));
    const donor=await history(["2m"],FROM,FROM+600);await finish(donor.id);
    const adjacent=await history(["2m"],FROM+600,FROM+1200),reads:number[]=[];
    await finish(adjacent.id,worker({afterRead:(job)=>{if(job.id===adjacent.id)reads.push(Number(job.cursor_unix));return Promise.resolve();}}));
    expect(reads[0]).toBe(FROM+600);
  });
});
