const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");
const { test } = require("node:test");

// Load the browser functions without bootstrapping the page or making requests.
const source = fs.readFileSync(`${__dirname}/../public/app.js`, "utf8");
const context = vm.createContext({});
vm.runInContext(source.slice(0, source.lastIndexOf("main().catch")), context);

const message = (...content) => ({ type: "message", content });
const text = (value) => ({ type: "output_text", text: value });

test("reads all message text while ignoring reasoning and tool items", () => {
  const result = context.summarizeResponse({ status: "completed", output: [
    { type: "reasoning", summary: [] }, message(text("Hello"), text("world")),
    { type: "function_call", name: "lookup" }, message(text("Again"))
  ] });
  assert.equal(result.text, "Hello\nworld\nAgain");
  assert.equal(result.status, "Latest response received.");
});

test("shows refusals, partial output, and provider failures", () => {
  const refusal = context.summarizeResponse({ status: "completed", output: [
    message({ type: "refusal", refusal: "Cannot help." })
  ] });
  assert.equal(refusal.text, "Cannot help.");
  assert.equal(refusal.status, "Response refused.");
  const partial = context.summarizeResponse({ status: "incomplete",
    incomplete_details: { reason: "max_output_tokens" }, output: [message(text("Partial"))] });
  assert.equal(partial.text, "Partial");
  assert.match(partial.status, /incomplete.*max_output_tokens/);
  const failed = context.summarizeResponse({ status: "failed",
    error: { message: "Try later", code: "server_error" } });
  assert.equal(failed.text, "Try later (server_error)");
  assert.equal(failed.status, "Response failed.");
  assert.equal(context.summarizeResponse({ output: [] }).text, "No text returned.");
});

test("summary labels missing usage and exposes input/output counts", () => {
  const nodes = Object.fromEntries([
    "#summary-requests", "#summary-tokens", "#summary-token-detail", "#summary-errors",
    "#summary-cost", "#summary-cost-detail"
  ].map((selector) => [selector, {}]));
  context.document = { querySelector: (selector) => nodes[selector] };
  context.renderSummary({ totals: {
    requests: 2, usageMissing: 1, totalTokens: 130, promptTokens: 100, completionTokens: 30,
    estimatedCost: 0.000123, costMissing: 1
  } });
  assert.equal(nodes["#summary-tokens"].textContent, "130");
  assert.match(nodes["#summary-token-detail"].textContent, /100 input · 30 output/);
  assert.match(nodes["#summary-token-detail"].textContent, /1 requests with unverified or missing usage/);
  assert.equal(nodes["#summary-cost"].textContent, "$0.000123");
  assert.match(nodes["#summary-cost-detail"].textContent, /Partial estimate · 1 of 2 requests unpriced/);
  context.renderSummary({ totals: { requests: 2, costMissing: 2 } });
  assert.equal(nodes["#summary-cost"].textContent, "Unavailable");
  context.renderSummary({ totals: { requests: 1, usageMissing: 1 } });
  assert.equal(nodes["#summary-tokens"].textContent, "Unavailable");
  context.renderSummary({ totals: { requests: 1, usageMissing: 0, totalTokens: 0 } });
  assert.equal(nodes["#summary-tokens"].textContent, "0");
});

test("cost formatting preserves small charges and distinguishes unknown from zero", () => {
  assert.equal(context.formatCost(0), "$0.0000");
  assert.equal(context.formatCost(0.0000001), "<$0.000001");
  assert.equal(context.formatCost(0.0001), "$0.000100");
  assert.equal(context.formatCost(1.25), "$1.2500");
  for (const value of [null, undefined, NaN, -1]) {
    assert.equal(context.formatCost(value), "Unavailable");
  }
});

test("test chat submits Responses input and displays output and usage", async () => {
  let submit;
  let request;
  const nodes = {
    "#chat-form": { addEventListener: (_, handler) => { submit = handler; } },
    "#settings-form": { elements: { namedItem: () => ({ value: "Be concise" }) } },
    "#chat-meta": {}, "#chat-output": {}, "#chat-raw-output": {}
  };
  context.document = { querySelector: (selector) => nodes[selector] };
  context.fetchJson = async (url, options) => {
    request = { url, body: JSON.parse(options.body) };
    return { status: "completed", output: [message(text("Hello"))], usage: { total_tokens: 20 } };
  };
  context.refreshStats = context.refreshBootstrap = async () => {};
  context.wireChat();
  await submit({ preventDefault() {}, target: { elements: {
    namedItem: (name) => ({ value: name === "message" ? "Hi" : "" })
  } } });
  assert.equal(request.url, "/api/test-chat");
  assert.deepEqual(request.body, { instructions: "Be concise", input: "Hi" });
  assert.equal(nodes["#chat-output"].textContent, "Hello");
  assert.match(nodes["#chat-meta"].textContent, /20 Tokens/);
  assert.equal(JSON.parse(nodes["#chat-raw-output"].textContent).status, "completed");
});

test("provider settings no longer collect credentials", () => {
  const values = {
    "provider.baseUrl": "https://api.openai.com/v1",
    "provider.defaultModel": "model",
    "gateway.modelAllowlist": "model",
    "testChat.systemPrompt": "Be concise"
  };
  const form = { elements: { namedItem(name) {
    assert.ok(Object.hasOwn(values, name), `unexpected field ${name}`);
    return { value: values[name] };
  } } };
  const result = JSON.parse(JSON.stringify(context.readForm(form)));
  assert.deepEqual(result.provider, { baseUrl: "https://api.openai.com/v1", defaultModel: "model" });
  const html = fs.readFileSync(`${__dirname}/../public/index.html`, "utf8");
  assert.doesNotMatch(html, /name="provider\.apiKey"/);
});

test("provider readiness follows the saved capability", () => {
  const ui = vm.createContext({});
  vm.runInContext(source.slice(0, source.lastIndexOf("main().catch")), ui);
  const nodes = new Proxy({}, { get(target, key) {
    return target[key] ||= { dataset: {} };
  } });
  ui.document = { querySelector: selector => nodes[selector] };
  const data = { state: { provider: { baseUrl: "", defaultModel: "model" }, network: { savedToken: "connected" } } };
  ui.updateProviderSummary(data);
  assert.equal(nodes["#provider-status"].textContent, "Configured");
  assert.equal(nodes["#test-chat-section"].hidden, false);
  data.state.network.savedToken = "";
  ui.updateProviderSummary(data);
  assert.equal(nodes["#provider-status"].textContent, "Needs Config");
  assert.equal(nodes["#test-chat-section"].hidden, true);
});
