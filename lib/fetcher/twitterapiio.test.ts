import assert from "node:assert/strict";
import { test } from "node:test";

const since = "2026-01-01T00:00:00Z";

test("timeline and search use a separate key and stop on a repeated cursor", async (t) => {
  const saved = { ...process.env };
  t.after(() => { process.env = saved; });
  process.env.TWITTERAPI_MIN_INTERVAL_MS = "0";
  process.env.TWITTERAPI_IO_KEY = "legacy";
  process.env.BLIPBIRD_API_KEY = "new";
  const { TwitterApiIoFetcher } = await import("./twitterapiio");
  const calls: URL[] = [];
  t.mock.method(globalThis, "fetch", async (url: URL, init: RequestInit) => {
    calls.push(url);
    assert.equal(url.origin, "https://api.blipbird.com");
    assert.equal(new Headers(init.headers).get("x-api-key"), "new");
    assert.equal(init.redirect, "error");
    const tweet = { id: String(calls.length), text: "post", createdAt: since };
    if (url.pathname === "/twitter/user/last_tweets") {
      return Response.json({ data: { tweets: [tweet] } });
    }
    return Response.json({ tweets: [tweet], has_next_page: true, next_cursor: "a+b=" });
  });
  const reader = new TwitterApiIoFetcher(() => {});
  const timeline = await reader.userRecentTweets("demo", since);
  assert.equal(timeline[0].authorHandle, "demo");
  const results = await reader.search("a & b", since, 10);
  assert.equal(results.length, 2);
  assert.equal(calls[1].pathname, "/twitter/tweet/advanced_search");
  assert.equal(calls[1].searchParams.get("query"), "a & b since:2026-01-01_00:00:00_UTC");
  assert.equal(calls[2].searchParams.get("cursor"), "a+b=");
});

test("a discontinued endpoint fails once without backoff or a host change", async (t) => {
  const saved = { ...process.env };
  t.after(() => { process.env = saved; });
  process.env.TWITTERAPI_IO_KEY = "legacy";
  process.env.BLIPBIRD_API_KEY = "  ";
  const { TwitterApiIoFetcher } = await import("./twitterapiio");
  const request = t.mock.method(globalThis, "fetch", async () => new Response(null, { status: 410 }));
  await assert.rejects(new TwitterApiIoFetcher().search("demo", since, 1), /api.twitterapi.io 410/);
  assert.equal(request.mock.callCount(), 1);
  const [url, init] = request.mock.calls[0].arguments;
  assert.equal(new URL(String(url)).origin, "https://api.twitterapi.io");
  assert.equal(new Headers(init?.headers).get("x-api-key"), "legacy");
});
