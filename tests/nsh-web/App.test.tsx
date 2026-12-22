import { expect, open, test } from "nsh/test";

// The server in run.mjs holds the actual HTTP response until the test tells
// it to finish. No sleeps or JS stub callbacks block the next browser action.
function start(scenario: string) {
  return open(".", { network: "live", storage: { case: scenario } });
}

test("share one load, retain data on refresh error and retry", async () => {
  const app = await start("retry");
  await app.press("id:resume");
  await app.waitFor("A result-1");
  await app.waitFor("B result-1");
  expect(app.texts()).toContain("loads 1 done 1");
  await app.press("id:A");
  await app.waitFor("B result-1 HTTP 503");
  await app.press("id:B");
  await app.waitFor("A result-3");
  await app.waitFor("B result-3");
  expect(app.texts()).toContain("loads 3 done 3");
});

test("the default lets the old flight finish without overwriting the new key", async () => {
  const app = await start("switch");
  await app.press("id:resume");
  await app.waitFor("loads 1 done 0");
  await app.press("id:switch");
  await app.waitFor("B new");
  expect(app.texts()).toContain("loads 2 done 1");
  await app.press("id:release");
  await app.waitFor("loads 2 done 2");
  expect(app.texts()).toContain("A new");
  expect(app.texts()).toContain("B new");
});

test("coalesce resume, reject obsolete authentication and isolate sessions", async () => {
  const app = await start("gate");
  await app.press("id:resume");
  await app.press("id:resume");
  await app.waitFor("verifying");
  await app.press("id:pause");
  await app.press("id:resume");
  await app.waitFor("denied");
  await app.press("id:release"); // first verification succeeds after the 401
  await app.waitFor("checks done 2");
  expect(app.shows("denied")).toBe(true);
  expect(app.texts()).toContain("loads 0 done 0");
  for (const n of [1, 2]) {
    await app.press("id:resume");
    await app.waitFor("verifying");
    expect(app.texts()).toContain(`loads ${n - 1} done ${n - 1}`);
    expect(app.shows("A account-1")).toBe(false);
    await app.press("id:release");
    await app.waitFor(`B account-${n}`);
    expect(app.texts()).toContain(`loads ${n} done ${n}`);
    await app.press("id:pause");
    await app.waitFor("paused");
  }
});

test("only the last unmount aborts the live HTTP response", async () => {
  const app = await start("abort");
  await app.press("id:opt-in");
  await app.press("id:resume");
  await app.waitFor("loads 1 done 0");
  await app.press("id:transport");
  await app.waitFor("both connected");
  await app.press("id:unmount A");
  await app.press("id:transport");
  await app.waitFor("one connected");
  await app.press("id:unmount B");
  await app.press("id:transport");
  await app.waitFor("none disconnected");
  expect(app.texts()).toContain("loads 1 done 0");
});

test("ready old reply cannot poison an immediate same-key remount or its refresh", async () => {
  const app = await start("remount");
  await app.waitFor("remount started 1 finished 0 dropped 0");
  await app.press("id:ready and unmount");
  await app.press("id:remount");
  await app.waitFor("remount started 2 finished 0 dropped 1");
  expect(app.shows("remount loading")).toBe(true);
  expect(app.shows("remount value 1")).toBe(false);
  await app.press("id:release remount");
  await app.waitFor("remount value 2");
  await app.press("id:refresh remount");
  await app.waitFor("remount started 3 finished 1 dropped 2");
  expect(app.shows("remount value 2")).toBe(true);
  await app.press("id:release remount");
  await app.waitFor("remount value 3");
  await app.waitFor("remount started 3 finished 2 dropped 3");
  await app.press("id:inspect remount");
});

test("cancelled owner queue entry never constructs the obsolete load", async () => {
  const app = await start("queue");
  await app.waitFor("queue constructed 0 result 0");
  await app.press("id:queue cancellation");
  await app.waitFor("queue constructed 1 result 42");
});
