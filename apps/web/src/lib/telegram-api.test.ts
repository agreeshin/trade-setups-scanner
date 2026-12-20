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
  await saveChannel(null, "BLAGO•TRIANGLE", "-1005898719996", signal());
  await channelAction("channel-1", "probe", signal());

  expect(fetch).toHaveBeenCalledTimes(2);
  const bodies = fetch.mock.calls.map(([, init]) => JSON.parse(String(init?.body)) as { requestId?: string });
  for (const body of bodies) {
    expect(body.requestId).toMatch(/^[0-9a-f]{32}$/);
  }
  expect(bodies[0]?.requestId).not.toBe(bodies[1]?.requestId);
});
