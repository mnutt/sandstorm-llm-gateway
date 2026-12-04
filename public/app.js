const state = {
  bootstrap: null,
  stats: null,
  providerEditorOpen: false
};

function qs(selector) {
  return document.querySelector(selector);
}

function setStatus(selector, text, isError = false) {
  const node = qs(selector);
  if (!node) {
    return;
  }
  node.textContent = text;
  node.dataset.error = isError ? "true" : "false";
  node.hidden = !text;
}

function fillForm(form, values, prefix = "") {
  Object.entries(values).forEach(([key, value]) => {
    if (value && typeof value === "object" && !Array.isArray(value)) {
      fillForm(form, value, `${prefix}${key}.`);
      return;
    }
    const field = form.elements.namedItem(`${prefix}${key}`);
    if (!field) {
      return;
    }
    field.value = value ?? "";
  });
}

function readForm(form) {
  return {
    provider: {
      authentication: form.elements.namedItem("provider.authentication").value,
      baseUrl: form.elements.namedItem("provider.baseUrl").value,
      defaultModel: form.elements.namedItem("provider.defaultModel").value
    },
    gateway: {
      modelAllowlist: form.elements.namedItem("gateway.modelAllowlist").value
    },
    testChat: {
      systemPrompt: form.elements.namedItem("testChat.systemPrompt").value
    }
  };
}

async function fetchJson(url, options = {}) {
  const response = await fetch(url, options);
  const data = await response.json();
  if (!response.ok) {
    throw new Error(extractErrorMessage(data));
  }
  return data;
}

function extractErrorMessage(data) {
  if (!data || typeof data !== "object") {
    return "Request failed";
  }
  if (typeof data.message === "string" && data.message.trim()) {
    return data.message;
  }
  if (typeof data.error === "string" && data.error.trim()) {
    return data.error;
  }
  if (data.error && typeof data.error === "object") {
    const message = typeof data.error.message === "string" ? data.error.message.trim() : "";
    const code = typeof data.error.code === "string" ? data.error.code.trim() : "";
    if (message && code) {
      return `${message} (${code})`;
    }
    if (message) {
      return message;
    }
    if (code) {
      return `Request failed (${code})`;
    }
  }
  return "Request failed";
}

function formatInt(value) {
  return new Intl.NumberFormat().format(Number(value || 0));
}

function formatCost(value) {
  if (typeof value !== "number" || !Number.isFinite(value) || value < 0) return "Unavailable";
  if (value > 0 && value < 0.000001) return "<$0.000001";
  return `$${value.toFixed(value > 0 && value < 0.01 ? 6 : 4)}`;
}

function providerDisplayName(baseUrl) {
  if (!baseUrl) {
    return "Provider";
  }
  if (baseUrl.includes("openai.com")) {
    return "OpenAI";
  }
  if (baseUrl.includes("anthropic.com")) {
    return "Anthropic";
  }
  if (baseUrl.includes("bedrock")) {
    return "Bedrock";
  }
  try {
    const url = new URL(baseUrl);
    return url.hostname.replace(/^api\./, "");
  } catch (_error) {
    return baseUrl;
  }
}

function setProviderEditorOpen(open) {
  state.providerEditorOpen = open;
  qs("#provider-config").hidden = !open;
  const button = qs("#focus-provider");
  if (button) {
    button.textContent = open ? "Close" : "Edit";
  }
}

function renderSummary(stats) {
  const totals = stats.totals || {};
  const requests = Number(totals.requests || 0);
  const totalTokens = Number(totals.totalTokens || 0);
  const errors = Number(totals.errors || 0);
  const errorRate = requests ? ((errors / requests) * 100).toFixed(1) : "0.0";

  qs("#summary-requests").textContent = formatInt(requests);
  const missing = Number(totals.usageMissing || 0);
  qs("#summary-tokens").textContent = requests > 0 && missing === requests ? "Unavailable" : formatInt(totalTokens);
  qs("#summary-token-detail").textContent = `${formatInt(totals.promptTokens)} input · ${formatInt(totals.completionTokens)} output${missing ? ` · ${formatInt(missing)} requests with unverified or missing usage` : ""}`;
  qs("#summary-errors").textContent = `${errorRate}%`;
  const costMissing = Number(totals.costMissing || 0);
  qs("#summary-cost").textContent = requests > 0 && costMissing === requests
    ? "Unavailable" : formatCost(totals.estimatedCost ?? 0);
  qs("#summary-cost-detail").textContent = costMissing
    ? `Partial estimate · ${formatInt(costMissing)} of ${formatInt(requests)} requests unpriced`
    : "Estimated USD · Last 500 logged requests";
}

function formatUsage(usage) {
  if (!usage?.reported) return "Unavailable";
  const parts = [`${formatInt(usage.prompt_tokens)} in`, `${formatInt(usage.completion_tokens)} out`];
  if (usage.cache_read_tokens != null) {
    parts.push(`${formatInt(usage.cache_read_tokens)} cached`);
    if (usage.cache_read_tokens <= usage.prompt_tokens) {
      parts.push(`${formatInt(usage.prompt_tokens - usage.cache_read_tokens)} uncached`);
    }
  }
  if (usage.cache_write_tokens != null) parts.push(`${formatInt(usage.cache_write_tokens)} cache writes`);
  return `${formatInt(usage.total_tokens)} (${parts.join(" / ")})`;
}

function escapeTableText(value) {
  return String(value ?? "").replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;");
}

function renderStats(stats) {
  state.stats = stats;
  renderSummary(stats);

  qs("#stats-table").innerHTML = stats.recent
    .map(
      (entry) => `
        <tr>
          <td>${new Date(entry.timestamp).toLocaleTimeString()}</td>
          <td>${entry.provider || ""}</td>
          <td>${escapeTableText(entry.model)}</td>
          <td>${formatUsage(entry.usage)}</td>
          <td>${formatCost(entry.cost_estimate?.usd)}</td>
          <td>${entry.latency || 0}</td>
          <td>${entry.status === "success" ? "200" : entry.status || "error"}</td>
        </tr>
      `
    )
    .join("");

  if (state.bootstrap) {
    updateProviderSummary(state.bootstrap);
  }
}

function updateProviderSummary(data) {
  const providerName = providerDisplayName(data.state.provider.baseUrl);
  const totals = state.stats?.totals || {};
  const modelCount = data.state.provider.defaultModel ? 1 : 0;
  const configured = Boolean(data.state.network.savedToken);

  qs("#provider-name").textContent = providerName;
  qs("#chat-provider").value = providerName;
  qs("#provider-status").textContent = configured ? "Configured" : "Needs Config";
  qs("#provider-status").dataset.state = configured ? "active" : "idle";
  qs("#provider-meta").textContent = `${modelCount} model${modelCount === 1 ? "" : "s"} · ${formatInt(totals.totalTokens || 0)} reported tokens`;
  qs("#test-chat-section").hidden = !configured;
  qs("#recent-requests-section").hidden = !configured;
  qs("#connect-network").hidden = Boolean(data.state.network.savedToken);
  qs("#disconnect-network").hidden = !Boolean(data.state.network.savedToken);

  if (!configured) {
    setProviderEditorOpen(true);
  } else if (!state.providerEditorOpen) {
    setProviderEditorOpen(false);
  }
}

function renderBootstrap(data) {
  state.bootstrap = data;
  fillForm(qs("#settings-form"), data.state);
  qs("#openai-settings").hidden = data.state.provider.baseUrl.trim().replace(/\/+$/, "") !== "https://api.openai.com/v1";
  updateProviderSummary(data);
  setStatus(
    "#network-status",
    data.state.network.savedToken
      ? `Connected through Sandstorm to ${providerDisplayName(data.state.network.baseUrl)}.`
      : `Not connected. Click Connect Provider to authorize access in Sandstorm.`
  );
}

async function refreshBootstrap() {
  const data = await fetchJson("/api/bootstrap");
  renderBootstrap(data);
}

async function refreshStats() {
  try {
    const stats = await fetchJson("/api/stats");
    renderStats(stats);
    qs("#stats-status").textContent = `Last updated ${new Date().toLocaleTimeString()}. Totals cover the last 500 logged requests.`;
  } catch (error) {
    qs("#stats-status").textContent = "Could not refresh usage. Displayed values may be out of date.";
  }
}

function wirePowerbox() {
  qs("#connect-network").addEventListener("click", () => {
    const rpcId = `pb-${Date.now()}`;
    const provider = { ...state.bootstrap.state.provider };

    function listener(event) {
      if (!event.data || event.data.rpcId !== rpcId) {
        return;
      }

      window.removeEventListener("message", listener);

      if (event.data.error) {
        setStatus("#network-status", String(event.data.error), true);
        return;
      }

      if (event.data.canceled) {
        setStatus("#network-status", "Request canceled.");
        return;
      }

      fetchJson("/api/network/claim", {
        method: "POST",
        headers: {
          "content-type": "application/json"
        },
        body: JSON.stringify({
          requestToken: event.data.token,
          baseUrl: provider.baseUrl,
          authentication: provider.authentication,
          saveLabel: "Conversation provider access"
        })
      })
        .then(async () => {
          await refreshBootstrap();
          setStatus("#network-status", "Provider connected through Sandstorm.");
        })
        .catch((error) => {
          setStatus("#network-status", error.message, true);
        });
    }

    window.addEventListener("message", listener);
    window.parent.postMessage(
      {
        powerboxRequest: {
          rpcId,
          query: [state.bootstrap.outboundSessionQuery],
          saveLabel: {
            defaultText: "Conversation provider access"
          }
        }
      },
      "*"
    );
  });

  qs("#disconnect-network").addEventListener("click", async () => {
    const button = qs("#disconnect-network");
    button.disabled = true;
    try {
      const result = await fetchJson("/api/network/disconnect", {
        method: "POST",
        headers: { "content-type": "application/json" }
      });
      await refreshBootstrap();
      setStatus("#network-status", result.warning || "Disconnected.");
    } catch (error) {
      setStatus("#network-status", error.message, true);
    } finally {
      button.disabled = false;
    }
  });
}

function wireSettings() {
  qs("#settings-form").addEventListener("submit", async (event) => {
    event.preventDefault();
    try {
      await fetchJson("/api/settings", {
        method: "POST",
        headers: {
          "content-type": "application/json"
        },
        body: JSON.stringify(readForm(qs("#settings-form")))
      });
      setStatus("#save-status", "Saved Provider Settings.");
      setProviderEditorOpen(false);
      await refreshBootstrap();
      await refreshStats();
    } catch (error) {
      setStatus("#save-status", error.message, true);
    }
  });
}

function summarizeResponse(result) {
  const text = (result.content || [])
    .filter((part) => part.type === "text" || part.type === "refusal")
    .map((part) => part.text).join("\n");
  const reason = result.finishReason || "Unknown";
  return { status: `Generation: ${reason}.`, text: result.error || text || "No text returned." };
}

function wireChat() {
  qs("#chat-form").addEventListener("submit", async (event) => {
    event.preventDefault();
    const message = event.target.elements.namedItem("message").value;
    const model = event.target.elements.namedItem("model").value;
    const systemPrompt = qs("#settings-form").elements.namedItem("testChat.systemPrompt").value;

    try {
      const result = await fetchJson("/api/test-chat", {
        method: "POST",
        headers: {
          "content-type": "application/json"
        },
        body: JSON.stringify({
          model: model || undefined,
          instructions: systemPrompt,
          input: message
        })
      });
      const usage = result?.usage?.input != null && result?.usage?.output != null ? `${formatInt(result.usage.input + result.usage.output)} Tokens` : "No usage reported";
      const summary = summarizeResponse(result);
      qs("#chat-meta").textContent = `${summary.status} ${usage}.`;
      qs("#chat-output").textContent = summary.text;
      qs("#chat-raw-output").textContent = JSON.stringify(result, null, 2);
      await refreshStats();
      await refreshBootstrap();
    } catch (error) {
      qs("#chat-meta").textContent = "Latest response failed.";
      qs("#chat-output").textContent = error.message;
      qs("#chat-raw-output").textContent = "";
    }
  });
}

function wireProviderButtons() {
  qs("#focus-provider").addEventListener("click", () => {
    const nextState = !state.providerEditorOpen;
    setProviderEditorOpen(nextState);
    if (nextState) {
      qs("#provider-config").scrollIntoView({ behavior: "smooth", block: "nearest" });
    }
  });

  qs("#cancel-provider-edit").addEventListener("click", async () => {
    setProviderEditorOpen(false);
    await refreshBootstrap();
  });
}

async function main() {
  await refreshBootstrap();
  await refreshStats();
  wirePowerbox();
  qs("#offer-conversation").addEventListener("click", async () => {
    try {
      await fetchJson("/api/conversation/offer", { method: "POST" });
    } catch (error) { setStatus("#network-status", error.message, true); }
  });
  wireSettings();
  wireChat();
  wireProviderButtons();
  // Also pick up requests from downstream clients while this page is open.
  setInterval(() => {
    if (!document.hidden) refreshStats();
  }, 10000);
}

main().catch((error) => {
  qs("#chat-output").textContent = error.message;
});
