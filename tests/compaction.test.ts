import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { normalizeContext } from "@earendil-works/pi-ai";
import { closeClaudeProcesses, runClaudeRequest } from "../src/claude-cli.ts";
import { CLAUDE_CODE_MODELS } from "../src/model-catalog.ts";
import type { NativeFrame } from "../src/native-types.ts";
import { streamClaudeCode, type ClaudeCodePayload } from "../src/stream.ts";
import { TurnRelay } from "../src/turn-relay.ts";

const block = { type: "compaction", content: "Keep the tag.", signature: "fixture", encrypted_content: "opaque" };
const diagnostic = "[ede_diagnostic] result_type=assistant last_content_type=compaction stop_reason=compaction";
const usage = { input_tokens: 0, output_tokens: 0 };
const iterations = [{ type: "compaction", input_tokens: 60, output_tokens: 532,
  cache_creation_input_tokens: 837, cache_read_input_tokens: 21, cache_creation: { ephemeral_1h_input_tokens: 7 } }];

// Like Claude Code 2.1.354, discard compaction blocks before sending user messages.
const fakeClaude = `#!/usr/bin/env node
import { readFileSync } from "node:fs";
import { createInterface } from "node:readline";
const send = value => console.log(JSON.stringify(value));
if (process.argv.includes("auth")) {
  send({loggedIn: true, authMethod: "claude.ai", subscriptionType: "test"});
  process.exit(0);
}
const settings = JSON.parse(readFileSync(process.argv[process.argv.indexOf("--settings") + 1], "utf8"));
const messages = [];
for await (const line of createInterface({input: process.stdin})) {
  const frame = JSON.parse(line);
  const message = frame.message;
  message.content = message.content.filter(b => b.type !== 'compaction');
  if (!messages.length) {
    if (process.env.CASE === 'missing') message.content.shift();
    if (process.env.CASE === 'ambiguous') message.content.unshift(message.content[0]);
    message.content.unshift({type: 'text', text: 'CLI reminder'});
  }
  messages.push(message);
  if (frame.shouldQuery === false) {
    send({type: 'result', num_turns: 0});
    continue;
  }
  if (frame.type === 'assistant') continue;
  const body = {...JSON.parse(settings.env.CLAUDE_CODE_EXTRA_BODY), messages};
  const res = await fetch(process.env.ANTHROPIC_BASE_URL + "/v1/messages", {method: "POST", body: JSON.stringify(body)});
  await res.text();
  messages.push({role: 'assistant', content: [{type: 'text', text: 'OK'}]});
  send({type: "rate_limit_event", rate_limit_info: {status: "allowed_warning", isUsingOverage: process.env.CASE?.startsWith("overage")}});
  if (process.env.CASE === "overage-exit") process.exit(1);
  const errors = [${JSON.stringify(diagnostic)}];
  if (process.env.CASE === "failure") errors.push("another error");
  send(body.compaction ? {type: "result", subtype: "error_during_execution", is_error: true, errors} : {type: "result", subtype: "success"});
}`;

test("on-demand compaction and replay use the ordinary Pi stream and relay", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "pi-claude-code-compact-"));
  t.after(() => rm(root, { force: true, recursive: true }));
  const executable = join(root, "claude.mjs");
  await writeFile(executable, fakeClaude, { mode: 0o755 });
  const model = CLAUDE_CODE_MODELS.find((m) => m.id === "claude-opus-5-5")!;
  let scenario = "";
  let request: { messages: { content: unknown[] }[]; compaction?: unknown; context_management?: unknown };
  let beta: string | undefined;
  const server = createServer(async (req, res) => {
    let body = "";
    for await (const chunk of req) body += chunk;
    request = JSON.parse(body);
    beta = String(req.headers["anthropic-beta"]);
    const compact = !!request.compaction;
    const content = compact ? { ...block, signature: scenario.endsWith("unsigned") ? "" : block.signature } : { type: "text", text: "OK" };
    const start = { type: "content_block_start", index: 0, content_block: content };
    const events = [
      { type: "message_start", message: { role: "assistant", content: [], usage } },
      start,
      ...(scenario === "duplicate" ? [start] : []),
      ...(scenario === "incomplete" ? [] : [{ type: "content_block_stop", index: 0 }]),
      { type: "message_delta", delta: { stop_reason: compact ? "compaction" : "end_turn" }, usage: compact ? { ...usage, iterations } : usage },
      { type: "message_stop" },
    ];
    res.writeHead(200, { "content-type": "text/event-stream" });
    for (const event of events) res.write(`data: ${JSON.stringify(event)}\n\n`);
    res.end();
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => server.close());
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  const start = TurnRelay.prototype.start;
  const launches = t.mock.method(TurnRelay.prototype, "start", function (this: TurnRelay) {
    Object.assign(this, { upstream: new URL(`http://127.0.0.1:${address.port}`) });
    return start.call(this);
  });

  function run(name: string) {
    scenario = name;
    return streamClaudeCode(model, normalizeContext({ messages: [{ role: "user", content: "original", timestamp: 0 }] }), {
      env: { PI_CLAUDE_CODE_COMMAND: executable, CASE: name, PI_CLAUDE_CODE_ALLOW_USAGE_CREDITS: "0" },
      timeoutMs: 5000,
      async onPayload(raw, target) {
        assert.equal(target, model);
        const payload = raw as ClaudeCodePayload;
        assert.equal(payload.api, "claude-code-stream-json");
        if (["replay", "missing", "ambiguous"].includes(name)) {
          payload.frames[0].message.content = [block, { type: "text", text: "continue" }];
        } else return { ...payload, compaction: { type: "summarize" } };
      },
    });
  }
  const stream = run("summarize");
  const events = [];
  for await (const event of stream) events.push(event.type);
  const out = await stream.result();
  assert.equal(out.stopReason, "stop", out.errorMessage);
  assert.deepEqual(events, ["start", "text_start", "text_delta", "text_end", "done"]);
  assert.equal(out.rawStopReason, "compaction");
  assert.deepEqual(out.content, [{ type: "text", text: block.content }]);
  assert.deepEqual(out.diagnostics?.find((d) => d.type === "claude-code.compaction")?.details?.block, block);
  assert.equal(out.usage.totalTokens, 1450);
  assert.equal(out.usage.cacheWrite1h, 7);
  assert.ok(out.usage.cost.total > 0);
  assert.equal(request!.context_management, null);
  assert.match(beta!, /compact-2026-09-04/);

  const replay = await run("replay").result();
  assert.equal(replay.stopReason, "stop", replay.errorMessage);
  assert.equal(request!.compaction, undefined);
  assert.deepEqual(request!.messages[0].content, [block, { type: "text", text: "continue" }]);
  assert.match(beta!, /compact-2026-09-04/);

  const previous = request!;
  for (const name of ["missing", "ambiguous"]) {
    const failed = await run(name).result();
    assert.equal(failed.stopReason, "error");
    assert.match(failed.errorMessage!, /compaction marker/);
    assert.equal(request!, previous, "do not forward an unverified checkpoint");
  }

  // A checkpoint-only replay frame must survive both zero-turn history ingestion
  // and a later warm turn, when only the new user frame goes through stdin.
  const input = {
    sessionId: "checkpoint-replay", model: model.id, systemPrompt: "test", manifest: [], extraBody: {},
    env: { PI_CLAUDE_CODE_COMMAND: executable }, timeoutMs: 5000,
  };
  t.after(() => closeClaudeProcesses(input.sessionId));
  const frames: NativeFrame[] = [
    { type: "user", message: { role: "user", content: [block] }, shouldQuery: false },
    { type: "assistant", message: { role: "assistant", content: [{ type: "text", text: "kept" }] } },
    { type: "user", message: { role: "user", content: [{ type: "text", text: "next" }] } },
  ];
  const first = await runClaudeRequest({ ...input, frames });
  const count = launches.mock.callCount();
  assert.deepEqual(frames[0].message.content, [block]);
  assert.deepEqual(request!.messages[0].content, [block]);
  await runClaudeRequest({ ...input, frames: [
    frames[0], frames[1], { ...frames[2], shouldQuery: false },
    { type: "assistant", message: { role: "assistant", content: first.message.content } },
    { type: "user", message: { role: "user", content: [{ type: "text", text: "again" }] } },
  ] });
  assert.deepEqual(request!.messages[0].content, [block]);
  assert.equal(request!.messages.length, 5);
  assert.equal(launches.mock.callCount(), count, "reuse the warm worker");

  for (const name of ["unsigned", "incomplete", "duplicate", "failure", "overage", "overage-unsigned", "overage-exit"]) {
    const rejected = await run(name).result();
    assert.equal(rejected.stopReason, "error", name);
    assert.deepEqual(rejected.content, []);
    assert.equal(rejected.diagnostics, undefined);
    if (name.startsWith("overage")) {
      assert.match(rejected.errorMessage!, /billing/);
      assert.equal(rejected.usage.totalTokens, 1450);
    }
  }
});
