import { createHash } from "node:crypto";
import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, readFileSync, realpathSync, renameSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import {
  createFakePluginHost, experimental_scanPublicSdkOnly, makePluginAgentConfigurationContext,
  makeThreadResponse,
} from "@get-bb/plugin-sdk/testing";
import plugin from "./server.ts";

const thread = makeThreadResponse({ providerId: "codex", environmentId: "env", updatedAt: 123 });
const env = {
  id: "env", projectId: thread.projectId, path: "/checkout with spaces", hostId: "local",
  hostLifecycle: "active", lifecycle: { phase: "active" }, status: "ready",
  isGitRepo: true, additionalPaths: [] as { path: string }[],
};
const caller = { threadId: thread.id, projectId: thread.projectId };

async function setup(t: TestContext) {
  const home = realpathSync(mkdtempSync(join(tmpdir(), "quaid-test-")));
  const original = process.env.HOME;
  const data = process.env.QUAID_HOME;
  process.env.HOME = home;
  process.env.QUAID_HOME = join(home, "data");
  mkdirSync(join(home, "data/enabled"), { recursive: true });
  const key = createHash("sha256").update(env.path).digest("hex");
  writeFileSync(join(home, "data/enabled", key), "d".repeat(64));
  t.after(() => {
    if (original === undefined) delete process.env.HOME;
    else process.env.HOME = original;
    if (data === undefined) delete process.env.QUAID_HOME;
    else process.env.QUAID_HOME = data;
    rmSync(home, { recursive: true, force: true });
  });

  // Exercise a real child process, including argv, stdin and working directory.
  const bin = join(home, ".local/bin");
  mkdirSync(bin, { recursive: true });
  const file = join(bin, "quaid-memory");
  writeFileSync(file, `#!${process.execPath}
const fs = require("node:fs");
const input = JSON.parse(fs.readFileSync(0, "utf8"));
fs.appendFileSync("calls", JSON.stringify({ args: process.argv.slice(2), input }) + "\\n");
if (input.query === "broken") process.stdout.write("invalid");
else if (input.query === "error") { console.error("sensitive"); process.exit(1); }
else console.log(JSON.stringify({context: input.query || "brief"}));
`, { mode: 0o700 });
  const calls = () => readFileSync(join(home, "calls"), "utf8").split("\n").filter(Boolean).map(row => JSON.parse(row));
  writeFileSync(join(home, "calls"), "");
  const state = { thread, env, primaryHostId: "local" as string | null };
  const { bb, harness } = createFakePluginHost({
    pluginId: "quaid",
    sdk: {
      system: { config: () => ({ primaryHostId: state.primaryHostId }) },
      threads: { get: () => state.thread },
      environments: { get: () => state.env },
    },
  });
  t.after(() => harness.lifecycle.dispose());
  await plugin(bb);
  const recall = (query: string) => harness.behavior.callAgentTool("quaid_recall", { query }, caller);
  const idle = (text: string | null) => harness.behavior.emitThreadEvent("thread.idle", {
    thread: state.thread, lastAssistantText: text,
  });
  return { harness, calls, state, file, recall, idle };
}

test("public SDK only", () => {
  const scan = experimental_scanPublicSdkOnly(process.cwd());
  assert.deepEqual(scan.violations, []);
  assert.deepEqual(scan.privateDependencies, []);
});

test("advertises only to local Codex sessions and requests the brief", async t => {
  const { harness } = await setup(t);
  const context = makePluginAgentConfigurationContext({ provider: { id: "codex" }, host: { id: "local" }, environment: {path: env.path} });
  const { tools } = await harness.behavior.resolveAgentConfiguration(context);
  assert.deepEqual(tools.map(tool => tool.name), ["quaid_recall"]);
  assert.match(tools[0].instructions!, /query ""/);
  for (const change of [
    { host: null }, { host: { id: "remote", name: "local" } }, { environment: null },
    { environment: { ...context.environment!, path: "/unregistered" } },
    { provider: { ...context.provider, id: "other" } },
  ]) {
    const result = await harness.behavior.resolveAgentConfiguration({ ...context, ...change });
    assert.deepEqual(result.tools, []);
  }
});

test("uses host scope and stdin for brief, search and final idle text", async t => {
  const { recall, idle, calls, harness } = await setup(t);
  const query = 'quoted "text"\n$(echo hello)';
  assert.equal(await recall(""), "brief");
  assert.equal(await recall(query), query);
  await idle("finished");
  const scope = { session: thread.id, cwd: env.path };
  assert.deepEqual(calls(), [
    { args: ["bb"], input: { ...scope, action: "recall", query: "" } },
    { args: ["bb"], input: { ...scope, action: "recall", query } },
    { args: ["bb"], input: { ...scope, action: "record", text: "finished", event_id: "bb:thread-1:123" } },
  ]);
  assert.equal(harness.inspection.sdk.callsTo("threads.send").length, 0);
});

test("fails closed at execution, even if a tool was previously selected", async t => {
  const { state, idle, recall, calls, harness } = await setup(t);
  for (const change of [
    { providerId: "other" }, { environmentId: null }, { workEnvironmentIds: ["extra"] },
    { projectId: "other" }, { archivedAt: 100 },
  ]) {
    state.thread = { ...thread, ...change };
    assert.equal(await recall("x"), "");
    await idle("ignored");
  }
  state.thread = thread;
  for (const change of [
    { hostId: "remote" }, { projectId: "other" }, { id: "other" }, { status: "destroyed" },
    { path: "/unregistered" }, { path: "relative" }, { path: "//server/share" }, { additionalPaths: [{ path: "/second" }] },
  ]) {
    state.env = { ...env, ...change };
    assert.equal(await recall("x"), "");
    await idle("ignored");
  }
  state.env = env;
  await idle(null);
  await idle(" ");
  await idle("x".repeat(262145));
  await assert.rejects(harness.behavior.callAgentTool("quaid_recall", { query: "", cwd: "/other" }, caller), /invalid/);
  state.primaryHostId = null;
  assert.equal(await recall("x"), "");
  await idle("ignored");
  assert.deepEqual(calls(), []);
});

test("ignores invalid responses, errors and symlink substitutions", async t => {
  const { recall, file, calls, harness } = await setup(t);
  assert.equal(await recall("broken"), "");
  assert.equal(await recall("error"), "");
  const substitute = file + ".other";
  renameSync(file, substitute);
  assert.equal(await recall("missing"), "");
  symlinkSync(substitute, file);
  assert.equal(await recall("symlink"), "");
  assert.equal(calls().length, 2);
  assert.deepEqual(harness.logEntries, []);
});
