const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");
const { test } = require("node:test");

// Load the browser functions without bootstrapping the page or making requests.
const source = fs.readFileSync(`${__dirname}/../public/app.js`, "utf8");
const context = vm.createContext({});
vm.runInContext(source.slice(0, source.lastIndexOf("main().catch")), context);

const text = (value) => ({ type: "text", text: value });

test("reads neutral content and preserves finish reasons", () => {
  const result = context.summarizeResponse({ finishReason: "Complete", content: [
    text("Hello"), { type: "toolCall", name: "lookup" }, text("world")
  ] });
  assert.equal(result.text, "Hello\nworld");
  assert.equal(result.status, "Generation: Complete.");
  const partial = context.summarizeResponse({ finishReason: "OutputLimit", content: [text("Partial")] });
  assert.equal(partial.text, "Partial");
  assert.match(partial.status, /OutputLimit/);
  const failed = context.summarizeResponse({ finishReason: "Failed", error: "Try later" });
  assert.equal(failed.text, "Try later");
  const refusal = context.summarizeResponse({ finishReason: "Refusal", content: [{ type: "refusal", text: "Cannot help." }] });
  assert.equal(refusal.text, "Cannot help.");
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

test("request usage shows cache misses including writes and preserves older totals", () => {
  const usage = {reported: true, total_tokens: 120, prompt_tokens: 100, completion_tokens: 20};
  assert.equal(context.formatUsage(usage), "120 (100 in / 20 out)");
  assert.equal(context.formatUsage({...usage, cache_read_tokens: 80, cache_write_tokens: 5}),
    "120 (100 in / 20 out / 80 cached / 20 uncached / 5 cache writes)");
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

test("test chat submits input and displays output and usage", async () => {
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
    return { finishReason: "Complete", content: [text("Hello")], usage: { input: 12, output: 8 } };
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
  assert.equal(JSON.parse(nodes["#chat-raw-output"].textContent).finishReason, "Complete");
});

test("provider settings no longer collect credentials", () => {
  const values = {
    "provider.baseUrl": "https://api.openai.com/v1",
    "provider.defaultModel": "model",
    "provider.authentication": "none",
    "testChat.systemPrompt": "Be concise"
  };
  const form = { elements: { namedItem(name) {
    assert.ok(Object.hasOwn(values, name), `unexpected field ${name}`);
    return { value: values[name] };
  } } };
  const result = JSON.parse(JSON.stringify(context.readForm(form)));
  assert.deepEqual(result.provider, { authentication: "none", baseUrl: "https://api.openai.com/v1", defaultModel: "model" });
  const html = fs.readFileSync(`${__dirname}/../public/index.html`, "utf8");
  assert.doesNotMatch(html, /name="provider\.apiKey"|name="gateway\.modelAllowlist"/);
  assert.match(html, /<select name="provider\.defaultModel"/);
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

test("fetched model selections preserve manual IDs and the saved chat allowlist", () => {
  const ui = vm.createContext({});
  vm.runInContext(source.slice(0, source.lastIndexOf("main().catch")), ui);
  const nodes = {};
  const element = () => ({
    replaceChildren(...items) { this.items = items; },
    append(...items) { this.items = items; },
    addEventListener(event, handler) { this[event] = handler; }
  });
  ui.document = {createElement: element, querySelector: key => nodes[key] ||= element()};
  vm.runInContext('state.models = ["main", "new"]; state.selectedModels = new Set(["custom"]); state.bootstrap = {state: {provider: {defaultModel: "main"}, gateway: {modelAllowlist: "custom"}}}; renderModelChoices("main")', ui);
  const checks = Object.fromEntries(nodes["#model-checkboxes"].items.map(({items: [box, id]}) => [id, box]));
  assert.ok(checks.main.checked && checks.main.disabled);
  assert.ok(checks.custom.checked);
  checks.new.checked = true;
  checks.new.change();
  assert.equal(vm.runInContext('[...state.selectedModels].join(", ")', ui), "custom, new");
  ui.renderModelChoices();
  assert.equal(nodes["#default-model"].value, "main");
  assert.ok(nodes["#model-checkboxes"].items.find(label => label.items[1] === "new").items[0].checked);
  assert.deepEqual(nodes["#chat-models"].items.map(option => option.value), ["main", "custom"]);
});
