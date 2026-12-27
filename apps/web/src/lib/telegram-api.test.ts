import { afterEach, expect, it, vi } from "vitest";
import { channelAction, saveChannel } from "./telegram-api";

const json = (value: unknown, status = 200) => new Response(JSON.stringify(value), { status });
const signal = () => new AbortController().signal;
afterEach(() => vi.unstubAllGlobals());

it("uses an HTTP-safe fallback request ID when randomUUID is unavailable", async () => {
  const original = globalThis.crypto;
  vi.stubGlobal("crypto", { getRandomValues: original.getRandomValues.bind(original) });
  const fetch = vi.fn<typeof globalThis.fetch>().mockResolvedValue(json({}));
  vi.stubGlobal("fetch", fetch);
  await saveChannel(null, "Triangles", "-1001234567890", signal(), 42);
  await channelAction("channel-1", "probe", signal());

  expect(fetch).toHaveBeenCalledTimes(2);
  const bodies = fetch.mock.calls.map(([, init]) => JSON.parse(String(init?.body)) as { requestId?: string });
  for (const body of bodies) {
    expect(body.requestId).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
  }
  expect(bodies[0]?.requestId).not.toBe(bodies[1]?.requestId);
});
