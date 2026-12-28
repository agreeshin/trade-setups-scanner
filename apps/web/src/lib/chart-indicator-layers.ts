import { bucketAt, shiftBucket, type ChartRange, type ChartTimeframe } from "./chart-api";
import {
  computationKey, isTriangleComputation,
  type IndicatorComputation, type IndicatorDivergence, type IndicatorEvent, type IndicatorImbalanceSegment, type IndicatorRay, type IndicatorResult, type IndicatorTriangle, type IndicatorValue,
} from "./chart-indicators";

export interface IndicatorPageMerge { result: IndicatorResult; changed: boolean }

/** A layer is refreshed only after its own calculation period closes a new candle. */
export function indicatorDue(instance: IndicatorComputation, previousAsOf: number, asOf: number, chartTimeframe: ChartTimeframe): boolean {
  // Imbalance pieces step on every 1m row: an open zone's boundaries can shrink intra-TF.
  // Triangles are evaluated on their own timeframe closes; RSI uses the chart timeframe.
  const periods: readonly ChartTimeframe[] = instance.definitionId === "pivot-high-ray" || instance.definitionId === "imbalance" ? ["1m"]
    : isTriangleComputation(instance) ? instance.params.timeframes : [chartTimeframe];
  return periods.some((period) => shiftBucket(bucketAt(previousAsOf, period), period, 1) <= asOf);
}

const sameQuality = (a: unknown, b: unknown): boolean => JSON.stringify(a) === JSON.stringify(b);
const sameOutputs = (a: readonly { name: string; quality: unknown }[], b: readonly { name: string; quality: unknown }[]): boolean =>
  a.length === b.length && a.every((item, index) => item.name === b[index]!.name && sameQuality(item.quality, b[index]!.quality));
const sameValue = (a: IndicatorValue, b: IndicatorValue): boolean => a.openAt === b.openAt && a.closeAt === b.closeAt && a.availableAt === b.availableAt
  && a.value === b.value && sameQuality(a.quality, b.quality);
const sameRay = (a: IndicatorRay, b: IndicatorRay): boolean => a.id === b.id && a.anchorAt === b.anchorAt && a.availableAt === b.availableAt
  && a.price === b.price && a.endedAt === b.endedAt && a.endAvailableAt === b.endAvailableAt && a.activeAtFrom === b.activeAtFrom;
const sameAnchor = (a: IndicatorDivergence["anchor"], b: IndicatorDivergence["anchor"]): boolean => a.priceAt === b.priceAt && a.rsiAt === b.rsiAt && a.price === b.price && a.rsi === b.rsi;
const sameZone = (a: IndicatorDivergence, b: IndicatorDivergence): boolean => a.id === b.id && a.direction === b.direction && a.startAt === b.startAt
  && a.endAt === b.endAt && a.throughAt === b.throughAt && a.price === b.price && a.rsi === b.rsi && a.multiplicity === b.multiplicity
  && a.endReason === b.endReason && sameAnchor(a.anchor, b.anchor);
const sameSegment = (a: IndicatorImbalanceSegment, b: IndicatorImbalanceSegment): boolean => a.id === b.id && a.timeframe === b.timeframe
  && a.direction === b.direction && a.lower === b.lower && a.upper === b.upper && a.originalLower === b.originalLower
  && a.originalUpper === b.originalUpper && a.startAt === b.startAt && a.endAt === b.endAt;
const sameTouch = (a: IndicatorTriangle["touches"][number], b: IndicatorTriangle["touches"][number]): boolean => a.at === b.at && a.price === b.price && a.side === b.side;
const samePole = (a: IndicatorTriangle["pole"], b: IndicatorTriangle["pole"]): boolean => a === b || (!!a && !!b && a.startAt === b.startAt && a.endAt === b.endAt
  && a.startPrice === b.startPrice && a.endPrice === b.endPrice);
const sameTriangle = (a: IndicatorTriangle, b: IndicatorTriangle): boolean => a.id === b.id && a.timeframe === b.timeframe && a.kind === b.kind
  && a.direction === b.direction && a.state === b.state && a.startAt === b.startAt && a.availableAt === b.availableAt && a.endAt === b.endAt
  && a.upperStart === b.upperStart && a.upperEnd === b.upperEnd && a.lowerStart === b.lowerStart && a.lowerEnd === b.lowerEnd
  && a.compressionPct === b.compressionPct && a.poleRatio === b.poleRatio && a.retestAt === b.retestAt && a.quality === b.quality
  && a.touches.length === b.touches.length && a.touches.every((touch, index) => sameTouch(touch, b.touches[index]!)) && samePole(a.pole, b.pole);
const sameEvent = (a: IndicatorEvent, b: IndicatorEvent): boolean => a.kind === b.kind && a.objectId === b.objectId && a.anchorAt === b.anchorAt
  && a.availableAt === b.availableAt;
const sameArray = <T>(a: readonly T[], b: readonly T[], same: (x: T, y: T) => boolean): boolean =>
  a.length === b.length && a.every((item, index) => same(item, b[index]!));
const segmentRoot = (segment: IndicatorImbalanceSegment): string =>
  JSON.stringify([segment.timeframe, segment.direction, segment.startAt, segment.originalLower, segment.originalUpper]);

/** Active imbalance pieces are the current remainder of one root zone: their boundaries can
 * shrink intra-TF and their public ID changes with the boundaries. A page returns every active
 * piece of a root, so the whole active remainder is replaced; closed pieces keep exact identity. */
function mergeSegments(
  previous: readonly IndicatorImbalanceSegment[] | undefined, page: readonly IndicatorImbalanceSegment[], range: ChartRange,
): { items: IndicatorImbalanceSegment[]; changed: boolean } {
  const pageActive = page.filter((segment) => segment.endAt === null);
  const pageClosed = page.filter((segment) => segment.endAt !== null);
  const pageRoots = new Set(page.map(segmentRoot));
  const previousActive = (previous ?? []).filter((segment) => segment.endAt === null);
  const retainedActive = previousActive.filter((segment) => !pageRoots.has(segmentRoot(segment)));
  const closed = mergeLayerItems((previous ?? []).filter((segment) => segment.endAt !== null), pageClosed, range, (segment) => segment.id,
    (segment) => segment.startAt >= range.from && segment.startAt < range.to, sameSegment);
  const active = [...retainedActive, ...pageActive];
  return { items: [...closed.items, ...active], changed: closed.changed || !sameArray(previousActive, active, sameSegment) };
}

/** Merge one authoritative page into the retained layer. The page owns objects originating in
 * [range.from, range.to); objects outside that interval stay untouched. Active objects anchored
 * before the page are still returned by the server and update their retained state. */
function mergeLayerItems<T>(
  previous: readonly T[] | undefined, page: readonly T[], range: ChartRange,
  keyOf: (item: T) => string, inRange: (item: T) => boolean, same: (a: T, b: T) => boolean,
): { items: T[]; changed: boolean } {
  const retained = new Map<string, T>(); const removed = new Map<string, T>(); let changed = false;
  if (previous) for (const item of previous) {
    if (inRange(item)) removed.set(keyOf(item), item); else retained.set(keyOf(item), item);
  }
  for (const item of page) {
    const key = keyOf(item); const old = retained.get(key) ?? removed.get(key);
    if (removed.has(key)) {
      if (same(removed.get(key)!, item)) removed.delete(key);
      else { removed.delete(key); changed = true; }
    } else if (old) { if (!same(old, item)) changed = true; } else changed = true;
    retained.set(key, item);
  }
  if (removed.size) changed = true;
  return { items: [...retained.values()], changed };
}

export function mergeIndicatorPage(previous: IndicatorResult | undefined, page: IndicatorResult, range: ChartRange, domain: ChartRange): IndicatorPageMerge {
  const values = mergeLayerItems(previous?.values, page.values, range, (point) => String(point.openAt),
    (point) => point.openAt >= range.from && point.openAt < range.to, sameValue);
  const objects = mergeLayerItems(previous?.objects, page.objects, range, (ray) => ray.id,
    (ray) => ray.anchorAt >= range.from && ray.anchorAt < range.to, sameRay);
  const zones = mergeLayerItems(previous?.zones, page.zones ?? [], range, (zone) => zone.id,
    (zone) => zone.startAt >= range.from && zone.startAt < range.to, sameZone);
  const segments = mergeSegments(previous?.imbalanceSegments, page.imbalanceSegments ?? [], range);
  const triangles = mergeLayerItems(previous?.triangles, page.triangles ?? [], range, (triangle) => triangle.id,
    (triangle) => triangle.startAt >= range.from && triangle.startAt < range.to, sameTriangle);
  const events = mergeLayerItems(previous?.events, page.events, range, (event) => `${event.kind}:${event.objectId}:${event.availableAt}`,
    (event) => event.availableAt >= range.from && event.availableAt < range.to, sameEvent);
  const mergedValues = values.items.filter((point) => point.openAt >= domain.from && point.openAt < domain.to).sort((a, b) => a.openAt - b.openAt);
  // Keep the server/object insertion order: triangle labels and overlapping imbalance fills
  // depend on it. A single page therefore renders in exactly the server's order.
  const mergedObjects = objects.items.filter((ray) => ray.anchorAt < domain.to && (ray.endedAt === null || ray.endedAt > domain.from))
    .sort((a, b) => a.anchorAt - b.anchorAt || a.id.localeCompare(b.id));
  const mergedZones = zones.items.filter((zone) => zone.startAt < domain.to && (zone.endAt === null || zone.endAt > domain.from));
  const mergedSegments = segments.items.filter((segment) => segment.startAt < domain.to && (segment.endAt === null || segment.endAt > domain.from));
  const mergedTriangles = triangles.items.filter((triangle) => triangle.startAt < domain.to && triangle.endAt > domain.from);
  const mergedEvents = events.items.sort((a, b) => a.availableAt - b.availableAt || a.objectId.localeCompare(b.objectId));
  let changed = previous === undefined || values.changed || objects.changed || zones.changed || segments.changed || triangles.changed || events.changed;
  if (previous) {
    if (mergedValues.length !== previous.values.length || mergedObjects.length !== previous.objects.length
      || (previous.zones?.length ?? 0) !== mergedZones.length
      || (previous.imbalanceSegments?.length ?? 0) !== mergedSegments.length
      || (previous.triangles?.length ?? 0) !== mergedTriangles.length
      || mergedEvents.length !== previous.events.length) changed = true;
    if (!sameQuality(previous.quality, page.quality) || !sameOutputs(previous.outputs, page.outputs) || previous.sourceManifestId !== page.sourceManifestId
      || computationKey(previous.instance) !== computationKey(page.instance)) changed = true;
  }
  if (previous && !changed) return { result: previous, changed: false };
  return {
    changed,
    result: {
      instance: previous?.instance ?? page.instance,
      quality: page.quality, outputs: page.outputs,
      ...(page.sourceManifestId !== undefined ? { sourceManifestId: page.sourceManifestId } : {}),
      values: mergedValues, objects: mergedObjects, events: mergedEvents,
      ...(mergedZones.length || page.zones !== undefined || previous?.zones !== undefined ? { zones: mergedZones } : {}),
      ...(mergedSegments.length || page.imbalanceSegments !== undefined || previous?.imbalanceSegments !== undefined ? { imbalanceSegments: mergedSegments } : {}),
      ...(mergedTriangles.length || page.triangles !== undefined || previous?.triangles !== undefined ? { triangles: mergedTriangles } : {}),
    },
  };
}

/** Deep equality for already parsed results; used to avoid rebuilding unchanged primitives. */
export function sameIndicatorResult(a: IndicatorResult | undefined, b: IndicatorResult | undefined): boolean {
  if (a === b) return true;
  if (!a || !b) return false;
  return computationKey(a.instance) === computationKey(b.instance) && sameQuality(a.quality, b.quality) && sameOutputs(a.outputs, b.outputs)
    && a.sourceManifestId === b.sourceManifestId
    && a.values.length === b.values.length && a.values.every((value, index) => sameValue(value, b.values[index]!))
    && a.objects.length === b.objects.length && a.objects.every((ray, index) => sameRay(ray, b.objects[index]!))
    && (a.zones?.length ?? 0) === (b.zones?.length ?? 0) && (a.zones ?? []).every((zone, index) => sameZone(zone, b.zones![index]!))
    && (a.imbalanceSegments?.length ?? 0) === (b.imbalanceSegments?.length ?? 0) && (a.imbalanceSegments ?? []).every((segment, index) => sameSegment(segment, b.imbalanceSegments![index]!))
    && (a.triangles?.length ?? 0) === (b.triangles?.length ?? 0) && (a.triangles ?? []).every((triangle, index) => sameTriangle(triangle, b.triangles![index]!))
    && a.events.length === b.events.length && a.events.every((event, index) => sameEvent(event, b.events[index]!));
}
