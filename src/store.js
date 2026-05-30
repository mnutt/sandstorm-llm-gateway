const fs = require("fs/promises");
const path = require("path");

const DATA_DIR = process.env.LLM_PROXY_DATA_DIR || "/var/llm-proxy";
const APP_STATE_PATH = path.join(DATA_DIR, "app-state.json");
const REQUEST_LOG_PATH = path.join(DATA_DIR, "request-log.json");

const DEFAULT_STATE = {
  gateway: {
    provider: "openai-compatible",
    modelAllowlist: "gpt-4o-mini"
  },
  upstream: {
    preset: "openai",
    canonicalUrl: "https://api.openai.com/v1",
    capToken: "",
    connectedAt: "",
    saveLabel: "upstream llm provider"
  },
  testChat: {
    model: "gpt-4o-mini",
    systemPrompt: "You are a concise assistant."
  },
  notes: {
    authorizationHeaderWarning:
      "This grain expects an upstream OpenAI-compatible capability. Direct provider API-key passthrough on the same Authorization header is not supported by Sandstorm's bridge proxy."
  }
};

async function ensureDirs() {
  await fs.mkdir(DATA_DIR, { recursive: true });
}

async function readJson(filePath, fallback) {
  try {
    const raw = await fs.readFile(filePath, "utf8");
    return JSON.parse(raw);
  } catch (error) {
    if (error.code === "ENOENT") {
      return fallback;
    }
    throw error;
  }
}

async function writeJson(filePath, value) {
  await fs.writeFile(filePath, JSON.stringify(value, null, 2) + "\n", "utf8");
}

async function loadState() {
  await ensureDirs();
  const stored = await readJson(APP_STATE_PATH, DEFAULT_STATE);
  return {
    ...DEFAULT_STATE,
    ...stored,
    gateway: {
      ...DEFAULT_STATE.gateway,
      ...(stored.gateway || {})
    },
    upstream: {
      ...DEFAULT_STATE.upstream,
      ...(stored.upstream || {})
    },
    testChat: {
      ...DEFAULT_STATE.testChat,
      ...(stored.testChat || {})
    },
    notes: {
      ...DEFAULT_STATE.notes,
      ...(stored.notes || {})
    }
  };
}

async function saveState(nextState) {
  await ensureDirs();
  await writeJson(APP_STATE_PATH, nextState);
}

async function loadRequestLog() {
  await ensureDirs();
  const logs = await readJson(REQUEST_LOG_PATH, []);
  return Array.isArray(logs) ? logs : [];
}

async function appendRequestLog(entry, maxEntries = 500) {
  const logs = await loadRequestLog();
  logs.unshift(entry);
  if (logs.length > maxEntries) {
    logs.length = maxEntries;
  }
  await writeJson(REQUEST_LOG_PATH, logs);
}

module.exports = {
  APP_STATE_PATH,
  REQUEST_LOG_PATH,
  DEFAULT_STATE,
  ensureDirs,
  loadState,
  saveState,
  loadRequestLog,
  appendRequestLog
};
