const crypto = require("crypto");
const express = require("express");
const http = require("http");
const path = require("path");

const { DOWNSTREAM_CANONICAL_URL, UPSTREAM_PRESETS } = require("./descriptors");
const { DEFAULT_STATE, appendRequestLog, loadRequestLog, loadState, saveState } = require("./store");

const PORT = Number(process.env.PORT || 8000);

const app = express();
let stateCache = null;

app.use(express.json({ limit: "2mb" }));
app.use(express.static(path.join(process.cwd(), "public")));

async function getState() {
  if (!stateCache) {
    stateCache = await loadState();
  }
  return stateCache;
}

async function persistState(nextState) {
  stateCache = nextState;
  await saveState(nextState);
}

function sanitizeState(state) {
  return {
    ...state,
    upstream: {
      ...state.upstream,
      capToken: state.upstream.capToken ? "connected" : ""
    }
  };
}

function defaultModel(state) {
  return state.testChat.model || state.gateway.modelAllowlist.split(",")[0]?.trim() || "gpt-4o-mini";
}

function normalizeUsage(payload) {
  const usage = payload?.usage || {};
  return {
    prompt_tokens: Number(usage.prompt_tokens) || 0,
    completion_tokens: Number(usage.completion_tokens) || 0,
    total_tokens:
      Number(usage.total_tokens) ||
      (Number(usage.prompt_tokens) || 0) + (Number(usage.completion_tokens) || 0)
  };
}

async function fetchJson(url, options = {}) {
  const response = await fetch(url, options);
  const text = await response.text();
  let data = null;
  try {
    data = text ? JSON.parse(text) : null;
  } catch (_error) {
    data = { raw: text };
  }
  if (!response.ok) {
    const message = data && typeof data === "object" ? JSON.stringify(data) : text;
    throw new Error(`HTTP ${response.status}: ${message}`);
  }
  return data;
}

function bridgeRequest({ method, path: requestPath, headers = {}, body = "" }) {
  return new Promise((resolve, reject) => {
    const req = http.request(
      {
        host: "http-bridge",
        port: 80,
        method,
        path: requestPath,
        headers
      },
      (res) => {
        const chunks = [];
        res.on("data", (chunk) => chunks.push(chunk));
        res.on("end", () => {
          const buffer = Buffer.concat(chunks);
          resolve({
            status: res.statusCode || 500,
            headers: {
              get(name) {
                const key = name.toLowerCase();
                const value = res.headers[key];
                return Array.isArray(value) ? value.join(", ") : value || null;
              }
            },
            text: async () => buffer.toString("utf8")
          });
        });
      }
    );

    req.on("error", reject);
    if (body) {
      req.write(body);
    }
    req.end();
  });
}

async function collectStats() {
  const logs = await loadRequestLog();
  const totals = logs.reduce(
    (acc, entry) => {
      acc.requests += 1;
      acc.promptTokens += Number(entry.usage.prompt_tokens) || 0;
      acc.completionTokens += Number(entry.usage.completion_tokens) || 0;
      acc.totalTokens += Number(entry.usage.total_tokens) || 0;
      acc.totalCost += Number(entry.cost) || 0;
      acc.successes += entry.status === "success" ? 1 : 0;
      acc.errors += entry.status === "error" ? 1 : 0;
      return acc;
    },
    {
      requests: 0,
      successes: 0,
      errors: 0,
      promptTokens: 0,
      completionTokens: 0,
      totalTokens: 0,
      totalCost: 0
    }
  );

  return {
    totals,
    recent: logs.slice(0, 10)
  };
}

async function capabilityFetch(state, requestPath, init = {}) {
  if (!state.upstream.capToken) {
    throw new Error("No upstream capability connected.");
  }

  const method = init.method || "GET";
  const targetUrl = `https://capability.invalid${requestPath}`;
  const headers = {
    ...(init.headers || {}),
    Authorization: `Bearer ${state.upstream.capToken}`
  };
  const body =
    typeof init.body === "string" || Buffer.isBuffer(init.body) ? init.body : init.body ? String(init.body) : "";

  const response = await bridgeRequest({
    method,
    path: targetUrl,
    headers,
    body
  });
  return {
    ...response,
    ok: response.status >= 200 && response.status < 300
  };
}

function logEntryBase(requestPath, model, status) {
  return {
    id: crypto.randomUUID(),
    timestamp: new Date().toISOString(),
    provider: "upstream-capability",
    model: model || "",
    status,
    path: requestPath,
    latency: 0,
    usage: {
      prompt_tokens: 0,
      completion_tokens: 0,
      total_tokens: 0
    },
    cost: 0
  };
}

async function proxyUpstreamJson(req, res, requestPath) {
  const state = await getState();
  if (!state.upstream.capToken) {
    res.status(412).json({
      error: "upstream_required",
      message: "Connect an upstream API capability before using the conversation API."
    });
    return;
  }

  const startedAt = Date.now();
  const requestedModel = req.body?.model || "";

  try {
    const response = await capabilityFetch(state, requestPath, {
      method: "POST",
      headers: {
        "content-type": "application/json"
      },
      body: JSON.stringify(req.body)
    });

    const text = await response.text();
    let payload = null;
    try {
      payload = text ? JSON.parse(text) : null;
    } catch (_error) {
      payload = null;
    }

    const entry = logEntryBase(requestPath, payload?.model || requestedModel, response.ok ? "success" : "error");
    entry.latency = Date.now() - startedAt;
    entry.usage = normalizeUsage(payload);
    entry.cost = Number(payload?.usage?.cost?.total_cost) || 0;
    await appendRequestLog(entry);

    res.status(response.status);
    res.type(response.headers.get("content-type") || "application/json");
    res.send(text);
  } catch (error) {
    console.error("upstream request failed", {
      path: requestPath,
      model: requestedModel,
      message: error.message
    });
    const entry = logEntryBase(requestPath, requestedModel, "error");
    entry.latency = Date.now() - startedAt;
    await appendRequestLog(entry);

    res.status(502).json({
      error: "upstream_unavailable",
      message: error.message
    });
  }
}

app.get("/api/bootstrap", async (_req, res) => {
  const state = await getState();
  res.json({
    downstreamCanonicalUrl: DOWNSTREAM_CANONICAL_URL,
    upstreamPresets: UPSTREAM_PRESETS,
    state: sanitizeState(state)
  });
});

app.get("/api/stats", async (_req, res) => {
  res.json(await collectStats());
});

app.post("/api/settings", async (req, res) => {
  const current = await getState();
  const nextState = {
    ...current,
    gateway: {
      ...current.gateway,
      ...(req.body.gateway || {})
    },
    upstream: {
      ...current.upstream,
      ...(req.body.upstream || {})
    },
    testChat: {
      ...current.testChat,
      ...(req.body.testChat || {})
    }
  };

  await persistState(nextState);

  res.json({
    ok: true,
    state: sanitizeState(nextState)
  });
});

app.post("/api/upstream/claim", async (req, res) => {
  const sessionId = req.get("x-sandstorm-session-id");
  if (!sessionId) {
    res.status(400).json({
      error: "missing_session_id",
      message: "Sandstorm session ID header is required for claiming powerbox requests."
    });
    return;
  }

  const current = await getState();
  const saveLabel = req.body.saveLabel || current.upstream.saveLabel;

  try {
    const claimResponse = await bridgeRequest({
      method: "POST",
      path: `/session/${sessionId}/claim`,
      headers: {
        "content-type": "application/json"
      },
      body: JSON.stringify({
        requestToken: req.body.requestToken,
        requiredPermissions: [],
        label: saveLabel
      })
    });
    const claimText = await claimResponse.text();
    const claim = claimText ? JSON.parse(claimText) : {};
    if (claimResponse.status < 200 || claimResponse.status >= 300) {
      throw new Error(`claim failed with ${claimResponse.status}: ${claimText}`);
    }

    const nextState = {
      ...current,
      upstream: {
        ...current.upstream,
        preset: req.body.preset || current.upstream.preset,
        canonicalUrl: req.body.canonicalUrl || current.upstream.canonicalUrl,
        capToken: claim.cap,
        connectedAt: new Date().toISOString(),
        saveLabel
      }
    };

    await persistState(nextState);

    res.json({
      ok: true,
      state: sanitizeState(nextState)
    });
  } catch (error) {
    console.error("upstream claim failed", {
      sessionId,
      message: error.message
    });
    res.status(502).json({
      error: "claim_failed",
      message: error.message
    });
  }
});

app.post("/api/upstream/disconnect", async (_req, res) => {
  const current = await getState();
  const nextState = {
    ...current,
    upstream: {
      ...current.upstream,
      capToken: "",
      connectedAt: ""
    }
  };

  await persistState(nextState);

  res.json({
    ok: true,
    state: sanitizeState(nextState)
  });
});

app.post("/api/test-chat", async (req, res) => {
  const state = await getState();
  req.body.model = req.body.model || defaultModel(state);
  await proxyUpstreamJson(req, res, "/v1/chat/completions");
});

app.get("/upstream/v1/models", async (_req, res) => {
  const state = await getState();
  try {
    const response = await capabilityFetch(state, "/v1/models", {
      method: "GET"
    });
    const text = await response.text();
    res.status(response.status);
    res.type(response.headers.get("content-type") || "application/json");
    res.send(text);
  } catch (error) {
    res.status(502).json({
      error: "upstream_unavailable",
      message: error.message
    });
  }
});

app.post("/upstream/v1/chat/completions", async (req, res) => {
  await proxyUpstreamJson(req, res, "/v1/chat/completions");
});

app.post("/upstream/v1/responses", async (req, res) => {
  await proxyUpstreamJson(req, res, "/v1/responses");
});

app.post("/conversation/v1/chat/completions", async (req, res) => {
  await proxyUpstreamJson(req, res, "/v1/chat/completions");
});

app.post("/conversation/v1/responses", async (req, res) => {
  await proxyUpstreamJson(req, res, "/v1/responses");
});

app.get("/conversation/.well-known/llm-conversation-api", async (_req, res) => {
  const state = await getState();
  res.json({
    canonical_url: DOWNSTREAM_CANONICAL_URL,
    endpoints: {
      chat_completions: "/conversation/v1/chat/completions",
      responses: "/conversation/v1/responses"
    },
    default_model: defaultModel(state),
    upstream_connected: Boolean(state.upstream.capToken)
  });
});

app.get("/healthz", async (_req, res) => {
  const state = await getState();
  res.json({
    ok: true,
    upstreamConnected: Boolean(state.upstream.capToken)
  });
});

app.listen(PORT, async () => {
  const initialState = {
    ...DEFAULT_STATE,
    ...(await loadState())
  };
  await persistState(initialState);
  console.log(`sandstorm-llm-proxy listening on ${PORT}`);
});
