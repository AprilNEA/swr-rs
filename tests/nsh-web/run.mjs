// Node 22+. Every scenario uses Chrome's real HTTP transport. Hold responses
// until the test releases them rather than racing against a timeout.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { createServer } from "node:http";

const oldKey = Promise.withResolvers();
const sessions = Array.from({ length: 3 }, () => Promise.withResolvers());
let releases = 0;
let denied = false;
let verifications = 0;
let attempts = 0;
let accounts = 0;

const opened = Promise.withResolvers();
const closed = Promise.withResolvers();
const observed = [];
let connections = 0;
let disconnected = false;

const server = createServer(async (req, res) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Cache-Control", "no-store");
  switch (req.url) {
    case "/retry/session/0":
    case "/switch/session/0":
    case "/abort/session/0":
      return res.end("ok");
    case "/retry/sites":
      if (++attempts === 2) res.statusCode = 503;
      return res.end(`result-${attempts}`);
    case "/switch/sites":
      await oldKey.promise;
      return res.end("old");
    case "/switch/other":
      return res.end("new");
    case "/switch/release":
      oldKey.resolve();
      return res.end("ok");

    case "/gate/session/0":
    case "/gate/session/1":
    case "/gate/session/2": {
      verifications++;
      const generation = Number(req.url.split("/").at(-1));
      if (generation === 1 && !denied) {
        denied = true;
        res.statusCode = 401;
        return res.end("denied");
      }
      await sessions[generation].promise;
      return res.end("ok");
    }
    case "/gate/release":
      sessions[releases++].resolve();
      return res.end("ok");
    case "/gate/sites":
      return res.end(`account-${++accounts}`);

    case "/abort/sites":
      connections++;
      res.on("close", () => {
        disconnected = true;
        closed.resolve();
      });
      res.write("incomplete"); // never end it: only the client can close it
      opened.resolve();
      return;
    case "/abort/both":
    case "/abort/one": {
      await opened.promise;
      if (connections !== 1 || disconnected) return res.end("unexpected connection count");
      const stage = req.url.split("/").at(-1);
      observed.push(stage);
      return res.end(`${stage} connected`);
    }
    case "/abort/none":
      await closed.promise;
      observed.push("none");
      return res.end(connections === 1 ? "none disconnected" : "duplicate request");
    default:
      res.writeHead(404);
      res.end();
  }
});
server.listen(0, "127.0.0.1");
await once(server, "listening");
try {
  const test = spawn("nsh", ["test", "--target", "web", ...process.argv.slice(2)], {
    cwd: import.meta.dirname,
    env: { ...process.env, SWR_TEST_ORIGIN: `http://127.0.0.1:${server.address().port}` },
    stdio: "inherit",
  });
  const [code] = await once(test, "exit");
  process.exitCode = code ?? 1;
  if (code === 0) {
    assert.deepEqual({ attempts, verifications, accounts }, { attempts: 3, verifications: 4, accounts: 2 });
    assert.equal(connections, 1);
    assert.deepEqual(observed, ["both", "one", "none"]);
    console.log("HTTP: one shared response stayed open with one consumer and closed with none.");
  }
} finally {
  server.close();
  server.closeAllConnections();
}
