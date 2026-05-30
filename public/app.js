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
      baseUrl: form.elements.namedItem("provider.baseUrl").value,
      apiKey: form.elements.namedItem("provider.apiKey").value,
      organization: form.elements.namedItem("provider.organization").value,
      project: form.elements.namedItem("provider.project").value,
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
  return `$${Number(value || 0).toFixed(2)}`;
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
  qs("#summary-tokens").textContent = formatInt(totalTokens);
  qs("#summary-cost").textContent = formatCost(totals.totalCost || 0);
  qs("#summary-errors").textContent = `${errorRate}%`;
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
          <td>${entry.model || ""}</td>
          <td>${formatInt(entry.usage?.total_tokens || 0)}</td>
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
  const configured = Boolean(data.state.provider.apiKeyConfigured);

  qs("#provider-name").textContent = providerName;
  qs("#chat-provider").value = providerName;
  qs("#provider-status").textContent = configured ? "Configured" : "Needs Config";
  qs("#provider-status").dataset.state = configured ? "active" : "idle";
  qs("#provider-meta").textContent = `${modelCount} model${modelCount === 1 ? "" : "s"} · ${formatInt(totals.totalTokens || 0)} tokens`;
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
  qs("#settings-form").elements.namedItem("provider.apiKey").value = "";
  qs("#api-key-status").textContent = data.state.provider.apiKeyConfigured
    ? "API Key Stored. Leave blank to keep the current key."
    : "No API Key Stored Yet.";
  updateProviderSummary(data);
  setStatus(
    "#network-status",
    data.state.network.savedToken
      ? `Connected to outbound HTTP for ${providerDisplayName(data.state.network.baseUrl)}.`
      : `Not connected. Exported downstream canonical URL: ${data.downstreamCanonicalUrl}`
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
  } catch (error) {
    qs("#stats-table").innerHTML = "";
  }
}

function wirePowerbox() {
  qs("#connect-network").addEventListener("click", () => {
    const rpcId = `pb-${Date.now()}`;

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
          saveLabel: "outbound HTTP access for llm provider"
        })
      })
        .then(async () => {
          await refreshBootstrap();
          setStatus("#network-status", "Outbound HTTP capability connected.");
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
          query: [state.bootstrap.outboundHttpQuery],
          saveLabel: {
            defaultText: "outbound HTTP access for llm provider"
          }
        }
      },
      "*"
    );
  });

  qs("#disconnect-network").addEventListener("click", async () => {
    await fetchJson("/api/network/disconnect", {
      method: "POST",
      headers: {
        "content-type": "application/json"
      }
    });
    await refreshBootstrap();
    setStatus("#network-status", "Disconnected.");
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
      setStatus(
        "#save-status",
        qs("#settings-form").elements.namedItem("provider.apiKey").value
          ? "Saved Provider Settings. API Key updated."
          : "Saved Provider Settings."
      );
      setProviderEditorOpen(false);
      await refreshBootstrap();
      await refreshStats();
    } catch (error) {
      setStatus("#save-status", error.message, true);
    }
  });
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
          messages: [
            { role: "system", content: systemPrompt },
            { role: "user", content: message }
          ]
        })
      });
      const usage = result?.usage?.total_tokens ? `${formatInt(result.usage.total_tokens)} Tokens` : "No usage reported";
      qs("#chat-meta").textContent = `Latest response received. ${usage}.`;
      qs("#chat-output").textContent = JSON.stringify(result, null, 2);
      await refreshStats();
      await refreshBootstrap();
    } catch (error) {
      qs("#chat-meta").textContent = "Latest response failed.";
      qs("#chat-output").textContent = error.message;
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
  wireSettings();
  wireChat();
  wireProviderButtons();
}

main().catch((error) => {
  qs("#chat-output").textContent = error.message;
});
