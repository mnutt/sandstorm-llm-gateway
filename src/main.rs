use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use axum::body::Body;
use axum::extract::State;
use axum::http::header::{CONTENT_ENCODING, CONTENT_LANGUAGE, CONTENT_TYPE};
use axum::http::{HeaderMap, HeaderValue, Response, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response as AxumResponse};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine as _;
use capnp::capability::FromClientHook;
use capnp::traits::HasTypeId;
use capnp_rpc::{rpc_twoparty_capnp, twoparty, RpcSystem};
use chrono::Utc;
use futures_util::io::AsyncReadExt as FuturesAsyncReadExt;
use sandstorm::grain_capnp;
use sandstorm::outbound_http_session_capnp::outbound_http_session as outbound;
use sandstorm::powerbox_capnp;
use sandstorm::sandstorm_http_bridge_capnp;
use sandstorm::util_capnp;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::net::{TcpListener, UnixStream};
use tokio::runtime::Builder;
use tokio::sync::Mutex;
use tokio::task::LocalSet;
use tokio_util::compat::TokioAsyncReadCompatExt;
use tower_http::services::ServeDir;
use url::Url;

mod pricing;

const PORT: u16 = 8000;
const DEFAULT_APP_ROOT: &str = "/opt/app";
const DATA_DIR: &str = "/var/llm-proxy";
const APP_STATE_PATH: &str = "/var/llm-proxy/app-state.json";
const REQUEST_LOG_PATH: &str = "/var/llm-proxy/request-log.json";
const DOWNSTREAM_CANONICAL_URL: &str = "https://sandstorm.io/llm-conversation-api/v1alpha1";
#[derive(Clone)]
struct AppContext {
    state: Arc<Mutex<PersistedState>>,
}

impl AppContext {
    async fn snapshot(&self) -> PersistedState {
        self.state.lock().await.clone()
    }

    async fn update_state(
        &self,
        update: impl FnOnce(&mut PersistedState) -> Result<(), AppError>,
    ) -> Result<(), AppError> {
        let mut guard = self.state.lock().await;
        let mut next = guard.clone();
        update(&mut next)?;
        save_state(&next).map_err(internal_error)?;
        *guard = next;
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedState {
    gateway: GatewaySettings,
    provider: ProviderSettings,
    network: NetworkSettings,
    test_chat: TestChatSettings,
    notes: Notes,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct GatewaySettings {
    provider: String,
    model_allowlist: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ProviderSettings {
    base_url: String,
    default_model: String,
    #[serde(default)]
    organization: String,
    #[serde(default)]
    project: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct NetworkSettings {
    #[serde(default)]
    managed_credentials: bool,
    #[serde(default)]
    outbound_http: bool,
    saved_token: String,
    connected_at: String,
    #[serde(default)]
    base_url: String,
    save_label: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TestChatSettings {
    system_prompt: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Notes {
    network_capability_warning: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RequestLogEntry {
    id: String,
    timestamp: String,
    provider: String,
    model: String,
    status: String,
    path: String,
    latency: u64,
    usage: Usage,
    #[serde(default)]
    cost_estimate: Option<pricing::CostEstimate>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct Usage {
    #[serde(default)]
    reported: bool,
    prompt_tokens: u64,
    completion_tokens: u64,
    total_tokens: u64,
}

#[derive(Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
struct RequestTotals {
    requests: u64,
    successes: u64,
    errors: u64,
    prompt_tokens: u64,
    completion_tokens: u64,
    total_tokens: u64,
    usage_missing: u64,
    estimated_cost: f64,
    cost_missing: u64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SettingsPayload {
    gateway: Option<GatewaySettingsPatch>,
    provider: Option<ProviderSettingsPatch>,
    network: Option<NetworkSettingsPatch>,
    test_chat: Option<TestChatSettingsPatch>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GatewaySettingsPatch {
    model_allowlist: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
#[serde(deny_unknown_fields)]
struct ProviderSettingsPatch {
    base_url: Option<String>,
    default_model: Option<String>,
    organization: Option<String>,
    project: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct NetworkSettingsPatch {
    save_label: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TestChatSettingsPatch {
    system_prompt: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ClaimPayload {
    request_token: String,
    save_label: String,
}

#[derive(Debug, Deserialize)]
struct TestChatPayload {
    model: Option<String>,
    input: String,
    #[serde(default)]
    instructions: String,
}

#[derive(Clone)]
struct BridgeClient {
    bridge: sandstorm_http_bridge_capnp::sandstorm_http_bridge::Client,
    sandstorm_api: grain_capnp::sandstorm_api::Client<capnp::any_pointer::Owned>,
}

struct RpcGuard {
    _task: tokio::task::JoinHandle<()>,
}

#[derive(Debug)]
struct AppError {
    status: StatusCode,
    message: String,
}

impl AppError {
    fn new(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
        }
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response<Body> {
        (
            self.status,
            Json(json!({
                "error": self.status.canonical_reason().unwrap_or("error").to_lowercase().replace(' ', "_"),
                "message": self.message
            })),
        )
            .into_response()
    }
}

impl Default for PersistedState {
    fn default() -> Self {
        Self {
            gateway: GatewaySettings {
                provider: "openai-compatible".to_string(),
                model_allowlist: "gpt-4.1-mini".to_string(),
            },
            provider: ProviderSettings {
                base_url: "https://api.openai.com/v1/".to_string(),
                default_model: "gpt-4.1-mini".to_string(),
                organization: String::new(),
                project: String::new(),
            },
            network: NetworkSettings {
                managed_credentials: true,
                outbound_http: true,
                saved_token: String::new(),
                connected_at: String::new(),
                base_url: String::new(),
                save_label: "OpenAI API access".to_string(),
            },
            test_chat: TestChatSettings {
                system_prompt: "You are a concise assistant.".to_string(),
            },
            notes: Notes {
                network_capability_warning: "Sandstorm holds the provider credential. New connections request GET and POST access to the approved base URL; it does not impose a spending limit.".to_string(),
            },
        }
    }
}

fn main() {
    if let Err(err) = run() {
        eprintln!("fatal error: {err}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), String> {
    let runtime = Builder::new_current_thread()
        .enable_io()
        .enable_time()
        .build()
        .map_err(|err| format!("failed to create tokio runtime: {err}"))?;
    let local = LocalSet::new();

    runtime.block_on(local.run_until(async {
        ensure_dirs()?;
        let mut state = load_state()?;
        let legacy_token = migrate_managed_credentials(&mut state);
        // Rewrite state on upgrade to remove legacy credential fields ignored by serde.
        save_state(&state)?;
        if let Some(token) = legacy_token {
            drop_saved_capability_best_effort(token).await;
        }
        let context = AppContext {
            state: Arc::new(Mutex::new(state)),
        };

        let public_dir = app_root().join("public");

        let app = Router::new()
            .route("/api/bootstrap", get(api_bootstrap))
            .route("/api/stats", get(api_stats))
            .route("/api/settings", post(api_settings))
            .route("/api/network/claim", post(api_network_claim))
            .route("/api/network/disconnect", post(api_network_disconnect))
            .route("/api/test-chat", post(api_test_chat))
            .route(
                "/conversation/.well-known/llm-conversation-api",
                get(api_conversation_descriptor),
            )
            .route(
                "/conversation//.well-known/llm-conversation-api",
                get(api_conversation_descriptor),
            )
            .route("/conversation/v1/models", get(api_models))
            .route("/conversation//v1/models", get(api_models))
            .route("/conversation/v1/responses", post(api_responses))
            .route("/conversation//v1/responses", post(api_responses))
            .fallback_service(ServeDir::new(public_dir).append_index_html_on_directories(true))
            .layer(middleware::from_fn(log_http_request))
            .with_state(context);

        let listener = TcpListener::bind(SocketAddr::from(([0, 0, 0, 0], PORT)))
            .await
            .map_err(|err| format!("failed to bind port {PORT}: {err}"))?;
        eprintln!("sandstorm-llm-proxy listening on {PORT}");
        axum::serve(listener, app)
            .await
            .map_err(|err| format!("server failed: {err}"))
    }))
}

fn app_root() -> PathBuf {
    std::env::var_os("LLM_PROXY_APP_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(DEFAULT_APP_ROOT))
}

async fn api_bootstrap(State(context): State<AppContext>) -> Result<Json<Value>, AppError> {
    let state = context.snapshot().await;
    Ok(Json(json!({
        "downstreamCanonicalUrl": DOWNSTREAM_CANONICAL_URL,
        "outboundSessionQuery": powerbox_query_for_outbound_session(&state.provider.base_url)
            .map_err(internal_error)?,
        "state": sanitize_state(&state),
    })))
}

async fn api_stats() -> Result<Json<Value>, AppError> {
    let logs = load_request_log().map_err(internal_error)?;
    let totals = request_totals(&logs);

    Ok(Json(json!({
        "totals": totals,
        "recent": logs.into_iter().take(10).collect::<Vec<_>>(),
    })))
}

fn request_totals(logs: &[RequestLogEntry]) -> RequestTotals {
    let mut totals = RequestTotals::default();
    for entry in logs {
        totals.requests += 1;
        if entry.status == "success" {
            totals.successes += 1;
        } else {
            totals.errors += 1;
        }
        if entry.usage.reported {
            totals.prompt_tokens += entry.usage.prompt_tokens;
            totals.completion_tokens += entry.usage.completion_tokens;
            totals.total_tokens += entry.usage.total_tokens;
        } else {
            totals.usage_missing += 1;
        }
        if let Some(cost) = entry
            .cost_estimate
            .as_ref()
            .and_then(|estimate| estimate.usd)
        {
            totals.estimated_cost += cost;
        } else {
            totals.cost_missing += 1;
        }
    }

    totals
}

async fn api_settings(
    State(context): State<AppContext>,
    Json(payload): Json<SettingsPayload>,
) -> Result<Json<Value>, AppError> {
    let mut token_to_drop = None;

    context
        .update_state(|next| apply_settings_payload(next, payload, &mut token_to_drop))
        .await?;

    if let Some(token) = token_to_drop {
        drop_saved_capability_best_effort(token).await;
    }

    Ok(Json(json!({ "ok": true })))
}

async fn api_network_claim(
    State(context): State<AppContext>,
    headers: HeaderMap,
    Json(payload): Json<ClaimPayload>,
) -> Result<Json<Value>, AppError> {
    let session_id = sandstorm_session_id(&headers)?;
    let current = context.snapshot().await;
    let save_label = if payload.save_label.trim().is_empty() {
        current.network.save_label.clone()
    } else {
        payload.save_label
    };
    let provider_base_url = normalize_base_url(&current.provider.base_url).map_err(|message| {
        AppError::new(
            StatusCode::BAD_REQUEST,
            format!("Configure a valid provider base URL before requesting managed API access: {message}"),
        )
    })?;
    let request_token = payload.request_token;
    let save_label_for_claim = save_label.clone();

    let saved_token = run_bridge_task(move |bridge| async move {
        claim_and_save_capability(&bridge, &session_id, &request_token, &save_label_for_claim).await
    })
    .await
    .map_err(bad_gateway_error)?;

    let mut token_to_drop = None;
    context
        .update_state(|next| {
            token_to_drop = clear_saved_network(&mut next.network);
            next.network.saved_token = saved_token;
            next.network.connected_at = Utc::now().to_rfc3339();
            next.network.base_url = provider_base_url;
            next.network.save_label = save_label;
            Ok(())
        })
        .await?;

    if let Some(token) = token_to_drop {
        drop_saved_capability_best_effort(token).await;
    }

    Ok(Json(json!({ "ok": true })))
}

async fn api_network_disconnect(
    State(context): State<AppContext>,
) -> Result<Json<Value>, AppError> {
    // Persist local disconnection before best-effort remote cleanup. Older
    // supervisors reject dropping app-provided capabilities.
    let mut token_to_drop = None;
    context
        .update_state(|next| {
            token_to_drop = clear_saved_network(&mut next.network);
            Ok(())
        })
        .await?;

    let mut warning = None;
    if let Some(token) = token_to_drop {
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            run_bridge_task(move |bridge| async move {
                drop_saved_capability(&bridge, &token).await
            }),
        ).await;
        if !matches!(result, Ok(Ok(()))) {
            eprintln!("disconnected locally; saved capability cleanup failed");
            warning = Some("Disconnected locally. Sandstorm could not remove the saved token. Revoke the connection in its provider to invalidate provider access.");
        }
    }
    Ok(Json(json!({ "ok": true, "warning": warning })))
}

async fn api_test_chat(
    State(context): State<AppContext>,
    Json(payload): Json<TestChatPayload>,
) -> Result<Response<Body>, AppError> {
    let state = context.snapshot().await;
    let body = test_chat_request(payload, &state.provider.default_model);
    proxy_provider_request(&state, "/responses", body).await
}

fn test_chat_request(payload: TestChatPayload, default_model: &str) -> Value {
    let model = payload
        .model
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| default_model.to_string());
    json!({
        "model": model,
        "input": payload.input,
        "instructions": payload.instructions,
        "store": false,
        "stream": false,
    })
}

async fn api_conversation_descriptor() -> Result<Json<Value>, AppError> {
    Ok(Json(json!({
        "canonical_url": DOWNSTREAM_CANONICAL_URL,
        "api_style": "openai-compatible",
        "preferred_api": "responses",
        "endpoints": {
            "models": "/conversation/v1/models",
            "responses": "/conversation/v1/responses",
        }
    })))
}

async fn api_models(State(context): State<AppContext>) -> Result<Json<Value>, AppError> {
    let state = context.snapshot().await;
    let mut ids = allowed_models(&state);
    if ids.is_empty() {
        ids.push(state.provider.default_model.clone());
    }

    let provider = provider_label(&state.provider.base_url);
    let data = ids
        .into_iter()
        .map(|id| {
            json!({
                "id": id,
                "object": "model",
                "created": 0,
                "owned_by": provider.as_str(),
            })
        })
        .collect::<Vec<_>>();

    Ok(Json(json!({
        "object": "list",
        "data": data,
    })))
}

async fn api_responses(
    State(context): State<AppContext>,
    Json(payload): Json<Value>,
) -> Result<Response<Body>, AppError> {
    let state = context.snapshot().await;
    proxy_provider_request(&state, "/responses", payload).await
}

fn apply_default_model(payload: &mut Value, default_model: &str) -> Result<String, AppError> {
    let object = payload.as_object_mut().ok_or_else(|| {
        AppError::new(
            StatusCode::BAD_REQUEST,
            "Request body must be a JSON object.",
        )
    })?;
    let model = match object.get("model") {
        None | Some(Value::Null) => default_model,
        Some(Value::String(model)) if model.trim().is_empty() => default_model,
        Some(Value::String(model)) => model.as_str(),
        Some(_) => {
            return Err(AppError::new(
                StatusCode::BAD_REQUEST,
                "Model must be a string.",
            ))
        }
    }
    .to_string();
    object.insert("model".to_string(), Value::String(model.clone()));
    Ok(model)
}

async fn proxy_provider_request(
    state: &PersistedState,
    provider_path: &'static str,
    mut payload: Value,
) -> Result<Response<Body>, AppError> {
    if state.network.saved_token.trim().is_empty() {
        return Err(AppError::new(
            StatusCode::PRECONDITION_FAILED,
            "Connect the provider through Powerbox before invoking the gateway.",
        ));
    }
    validate_stream_option(&payload)?;
    let provider_base_url = normalize_base_url(&state.provider.base_url).map_err(|message| {
        AppError::new(
            StatusCode::BAD_REQUEST,
            format!("Invalid provider base URL: {message}"),
        )
    })?;
    let connected_base_url = normalize_base_url(&state.network.base_url).unwrap_or_default();
    if connected_base_url != provider_base_url {
        return Err(AppError::new(
            StatusCode::PRECONDITION_FAILED,
            "Reconnect managed API access after changing the provider base URL.",
        ));
    }
    // Apply the fallback to the forwarded body, not just the request log.
    let requested_model = apply_default_model(&mut payload, &state.provider.default_model)?;
    let started = std::time::Instant::now();
    let requested_tier = payload
        .get("service_tier")
        .and_then(Value::as_str)
        .map(str::to_string);

    if payload.get("stream").and_then(Value::as_bool) == Some(true) {
        return proxy_streaming_request(
            state.clone(),
            provider_path,
            payload,
            requested_model,
            requested_tier,
            started,
        )
        .await;
    }

    let network_token = state.network.saved_token.clone();
    let provider_headers = provider_request_headers(&state.provider).map_err(bad_gateway_error)?;
    let response = run_bridge_task(move |bridge| async move {
        let session = restore_saved_outbound_session(&bridge, &network_token).await?;
        let request_body = serde_json::to_vec(&payload)
            .map_err(|err| format!("failed to encode request body: {err}"))?;
        send_provider_request(session, provider_path, request_body, provider_headers).await
    })
    .await
    .map_err(bad_gateway_error)?;

    let content_type = response
        .headers
        .get(CONTENT_TYPE)
        .cloned()
        .unwrap_or_else(|| HeaderValue::from_static("application/json"));
    let parsed = response_metadata(&response.body, content_type.to_str().unwrap_or(""));
    record_provider_response(
        state,
        provider_path,
        &requested_model,
        requested_tier.as_deref(),
        started,
        response.status,
        parsed,
    )
    .map_err(internal_error)?;

    let mut outgoing = Response::builder().status(response.status);
    outgoing = outgoing.header(CONTENT_TYPE, content_type);
    for name in [CONTENT_ENCODING, CONTENT_LANGUAGE] {
        if let Some(value) = response.headers.get(&name) {
            outgoing = outgoing.header(name, value);
        }
    }
    for name in API_RESPONSE_HEADERS {
        for value in response.headers.get_all(*name) {
            outgoing = outgoing.header(*name, value);
        }
    }
    outgoing
        .body(Body::from(response.body))
        .map_err(|err| internal_error(format!("failed to build response: {err}")))
}

fn sanitize_state(state: &PersistedState) -> Value {
    json!({
        "gateway": {
            "provider": state.gateway.provider,
            "modelAllowlist": state.gateway.model_allowlist,
        },
        "provider": {
            "baseUrl": state.provider.base_url,
            "defaultModel": state.provider.default_model,
            "organization": state.provider.organization,
            "project": state.provider.project,
        },
        "network": {
            "savedToken": if state.network.saved_token.is_empty() { "" } else { "connected" },
            "connectedAt": state.network.connected_at,
            "baseUrl": state.network.base_url,
            "saveLabel": state.network.save_label,
        },
        "testChat": {
            "systemPrompt": state.test_chat.system_prompt,
        },
    })
}

fn clear_saved_network(network: &mut NetworkSettings) -> Option<String> {
    let token = std::mem::take(&mut network.saved_token);
    network.connected_at.clear();
    network.base_url.clear();
    if token.is_empty() {
        None
    } else {
        Some(token)
    }
}

fn apply_settings_payload(
    state: &mut PersistedState,
    payload: SettingsPayload,
    token_to_drop: &mut Option<String>,
) -> Result<(), AppError> {
    if let Some(gateway) = payload.gateway {
        if let Some(value) = gateway.model_allowlist {
            state.gateway.model_allowlist = value;
        }
    }

    if let Some(provider) = payload.provider {
        if let Some(value) = provider.base_url {
            let normalized = normalize_base_url(&value).map_err(|message| {
                AppError::new(
                    StatusCode::BAD_REQUEST,
                    format!("Invalid provider base URL: {message}"),
                )
            })?;
            state.provider.base_url = value;
            if !state.network.saved_token.is_empty()
                && normalize_base_url(&state.network.base_url).ok() != Some(normalized)
            {
                *token_to_drop = clear_saved_network(&mut state.network);
            }
        }
        if let Some(value) = provider.default_model {
            state.provider.default_model = value;
        }
        if let Some(value) = provider.organization {
            state.provider.organization = value;
        }
        if let Some(value) = provider.project {
            state.provider.project = value;
        }
        provider_request_headers(&state.provider)
            .map_err(|message| AppError::new(StatusCode::BAD_REQUEST, message))?;
    }

    if let Some(network) = payload.network {
        if let Some(value) = network.save_label {
            state.network.save_label = value;
        }
    }

    if let Some(test_chat) = payload.test_chat {
        if let Some(value) = test_chat.system_prompt {
            state.test_chat.system_prompt = value;
        }
    }

    Ok(())
}

fn ensure_dirs() -> Result<(), String> {
    std::fs::create_dir_all(DATA_DIR)
        .map_err(|err| format!("failed to create data directory {DATA_DIR}: {err}"))
}

fn load_state() -> Result<PersistedState, String> {
    ensure_dirs()?;
    match std::fs::read_to_string(APP_STATE_PATH) {
        Ok(raw) => serde_json::from_str(&raw)
            .map_err(|err| format!("failed to parse state file {APP_STATE_PATH}: {err}")),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(PersistedState::default()),
        Err(err) => Err(format!("failed to read state file {APP_STATE_PATH}: {err}")),
    }
}

fn save_state(state: &PersistedState) -> Result<(), String> {
    ensure_dirs()?;
    std::fs::write(
        APP_STATE_PATH,
        serde_json::to_vec_pretty(state)
            .map_err(|err| format!("failed to encode app state: {err}"))?,
    )
    .map_err(|err| format!("failed to write state file {APP_STATE_PATH}: {err}"))
}

fn load_request_log() -> Result<Vec<RequestLogEntry>, String> {
    ensure_dirs()?;
    match std::fs::read_to_string(REQUEST_LOG_PATH) {
        Ok(raw) => serde_json::from_str(&raw)
            .map_err(|err| format!("failed to parse request log {REQUEST_LOG_PATH}: {err}")),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(err) => Err(format!(
            "failed to read request log {REQUEST_LOG_PATH}: {err}"
        )),
    }
}

fn append_request_log(entry: RequestLogEntry) -> Result<(), String> {
    let mut logs = load_request_log()?;
    logs.insert(0, entry);
    if logs.len() > 500 {
        logs.truncate(500);
    }
    std::fs::write(
        REQUEST_LOG_PATH,
        serde_json::to_vec_pretty(&logs)
            .map_err(|err| format!("failed to encode request log: {err}"))?,
    )
    .map_err(|err| format!("failed to write request log {REQUEST_LOG_PATH}: {err}"))
}

fn provider_response_succeeded(status: StatusCode, payload: Option<&Value>) -> bool {
    status.is_success()
        && !payload.is_some_and(|value| {
            value.get("error").is_some_and(|error| !error.is_null())
                || matches!(
                    value.get("status").and_then(Value::as_str),
                    Some("failed" | "incomplete" | "cancelled")
                )
        })
}

// Responses streams repeat snapshots. Only the terminal event contains final usage;
// count it once, without altering the bytes forwarded to downstream clients.
fn response_metadata(body: &[u8], content_type: &str) -> Option<Value> {
    if !content_type
        .split(';')
        .next()?
        .trim()
        .eq_ignore_ascii_case("text/event-stream")
    {
        return serde_json::from_slice(body).ok();
    }
    let text = std::str::from_utf8(body)
        .ok()?
        .replace("\r\n", "\n")
        .replace('\r', "\n");
    let mut terminal = None;
    for event in text.split("\n\n") {
        let data = event
            .lines()
            .filter_map(|line| {
                line.strip_prefix("data:")
                    .map(|value| value.strip_prefix(' ').unwrap_or(value))
            })
            .collect::<Vec<_>>()
            .join("\n");
        let Ok(value) = serde_json::from_str::<Value>(&data) else {
            continue;
        };
        match value.get("type").and_then(Value::as_str) {
            Some("response.completed" | "response.incomplete" | "response.failed") => {
                terminal = value.get("response").filter(|v| v.is_object()).cloned();
            }
            Some("error") => {
                terminal = Some(json!({"status": "failed", "error": value}));
            }
            _ => {}
        }
    }
    // A truncated stream must not be logged as a successful zero-token request.
    terminal.or_else(|| Some(json!({"status": "incomplete"})))
}

fn normalize_usage(payload: &Value) -> Usage {
    let Some(usage) = payload.get("usage") else {
        return Usage::default();
    };
    let (Some(prompt_tokens), Some(completion_tokens)) = (
        usage.get("input_tokens").and_then(Value::as_u64),
        usage.get("output_tokens").and_then(Value::as_u64),
    ) else {
        return Usage::default();
    };
    let total_tokens = usage
        .get("total_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(prompt_tokens + completion_tokens);
    Usage {
        reported: true,
        prompt_tokens,
        completion_tokens,
        total_tokens,
    }
}

fn provider_label(base_url: &str) -> String {
    Url::parse(base_url)
        .ok()
        .and_then(|url| url.host_str().map(str::to_string))
        .unwrap_or_else(|| "provider".to_string())
}

fn allowed_models(state: &PersistedState) -> Vec<String> {
    let mut models = state
        .gateway
        .model_allowlist
        .split(',')
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .collect::<Vec<_>>();

    if !state.provider.default_model.trim().is_empty()
        && !models
            .iter()
            .any(|value| value == &state.provider.default_model)
    {
        models.insert(0, state.provider.default_model.clone());
    }

    models
}

fn sandstorm_session_id(headers: &HeaderMap) -> Result<String, AppError> {
    headers
        .get("x-sandstorm-session-id")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string)
        .ok_or_else(|| {
            AppError::new(
                StatusCode::BAD_REQUEST,
                "Missing X-Sandstorm-Session-Id header.",
            )
        })
}

fn powerbox_query_for_outbound_session(base_url: &str) -> Result<String, String> {
    let mut message = capnp::message::Builder::new_default();
    let mut descriptor = message.init_root::<powerbox_capnp::powerbox_descriptor::Builder<'_>>();
    let mut tags = descriptor.reborrow().init_tags(1);
    let mut tag = tags.reborrow().get(0);
    tag.set_id(outbound::Client::TYPE_ID);
    let value = tag.init_value();
    let mut powerbox_tag = value.init_as::<outbound::powerbox_tag::Builder<'_>>();
    powerbox_tag.set_base_url(&normalize_base_url(base_url)?);
    {
        let mut methods = powerbox_tag.reborrow().init_methods(2);
        methods.set(0, outbound::Method::Get);
        methods.set(1, outbound::Method::Post);
    }
    powerbox_tag
        .reborrow()
        .init_authentication_methods(1)
        .get(0)
        .set_kind(outbound::powerbox_tag::authentication_method::Kind::Bearer);
    let mut bytes = Vec::new();
    capnp::serialize_packed::write_message(&mut bytes, &message)
        .map_err(|err| format!("failed to encode powerbox query: {err}"))?;
    Ok(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes))
}

fn normalize_base_url(base_url: &str) -> Result<String, String> {
    let parsed = Url::parse(base_url.trim()).map_err(|err| format!("{err}"))?;
    if parsed.scheme() != "http" && parsed.scheme() != "https" {
        return Err("URL must use http or https".to_string());
    }
    if parsed.host_str().is_none() {
        return Err("URL must include a host".to_string());
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err("URL must not include credentials".to_string());
    }
    if parsed.query().is_some() {
        return Err("URL must not include a query string".to_string());
    }
    if parsed.fragment().is_some() {
        return Err("URL must not include a fragment".to_string());
    }
    Ok(parsed.as_str().trim_end_matches('/').to_string())
}

async fn run_local_task<T, F, Fut>(factory: F) -> Result<T, String>
where
    T: Send + 'static,
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Result<T, String>> + 'static,
{
    tokio::task::spawn_blocking(move || {
        let runtime = Builder::new_current_thread()
            .enable_io()
            .enable_time()
            .build()
            .map_err(|err| format!("failed to create local tokio runtime: {err}"))?;
        let local = LocalSet::new();
        runtime.block_on(local.run_until(factory()))
    })
    .await
    .map_err(|err| format!("local runtime task failed: {err}"))?
}

async fn run_bridge_task<T, F, Fut>(f: F) -> Result<T, String>
where
    T: Send + 'static,
    F: FnOnce(BridgeClient) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Result<T, String>> + 'static,
{
    run_local_task(move || async move { with_bridge_client(f).await }).await
}

async fn with_bridge_client<T, F, Fut>(f: F) -> Result<T, String>
where
    F: FnOnce(BridgeClient) -> Fut,
    Fut: std::future::Future<Output = Result<T, String>>,
{
    let stream = UnixStream::connect("/tmp/sandstorm-api")
        .await
        .map_err(|err| format!("failed to connect to /tmp/sandstorm-api: {err}"))?;
    let (reader, writer) = FuturesAsyncReadExt::split(stream.compat());
    let network = twoparty::VatNetwork::new(
        reader,
        writer,
        rpc_twoparty_capnp::Side::Client,
        Default::default(),
    );

    let mut rpc_system = RpcSystem::new(Box::new(network), None);
    let bridge: sandstorm_http_bridge_capnp::sandstorm_http_bridge::Client =
        rpc_system.bootstrap(rpc_twoparty_capnp::Side::Server);
    let rpc_guard = RpcGuard {
        _task: tokio::task::spawn_local(async move {
            let _ = rpc_system.await;
        }),
    };

    let api_response = bridge
        .get_sandstorm_api_request()
        .send()
        .promise
        .await
        .map_err(|err| format!("failed to get SandstormApi: {err}"))?;
    let sandstorm_api = api_response
        .get()
        .map_err(|err| format!("failed to decode SandstormApi response: {err}"))?
        .get_api()
        .map_err(|err| format!("missing SandstormApi capability: {err}"))?;

    let client = BridgeClient {
        bridge,
        sandstorm_api,
    };
    let result = f(client).await;
    drop(rpc_guard);
    result
}

async fn claim_and_save_capability(
    bridge: &BridgeClient,
    session_id: &str,
    request_token: &str,
    label: &str,
) -> Result<String, String> {
    let mut context_request = bridge.bridge.get_session_context_request();
    context_request.get().set_id(session_id);
    let context_response = context_request
        .send()
        .promise
        .await
        .map_err(|err| format!("failed to get session context: {err}"))?;
    let context = context_response
        .get()
        .map_err(|err| format!("failed to decode session context response: {err}"))?
        .get_context()
        .map_err(|err| format!("missing session context capability: {err}"))?;

    let mut claim_request = context.claim_request_request();
    claim_request.get().set_request_token(request_token);
    let mut permissions = claim_request.get().init_required_permissions(2);
    permissions.set(0, true);
    permissions.set(1, false);
    let claim_response = claim_request
        .send()
        .promise
        .await
        .map_err(|err| format!("claimRequest() failed: {err}"))?;
    let claimed_cap = claim_response
        .get()
        .map_err(|err| format!("failed to decode claimRequest() response: {err}"))?
        .get_cap();

    let mut save_request = bridge.sandstorm_api.save_request();
    save_request
        .get()
        .get_cap()
        .set_as(claimed_cap)
        .map_err(|err| format!("failed to pass claimed capability to save(): {err}"))?;
    init_localized_text(save_request.get().init_label(), label);
    let save_response = save_request
        .send()
        .promise
        .await
        .map_err(|err| format!("SandstormApi.save() failed: {err}"))?;
    let token = save_response
        .get()
        .map_err(|err| format!("failed to decode save() response: {err}"))?
        .get_token()
        .map_err(|err| format!("save() returned no token: {err}"))?;
    Ok(hex_encode(token))
}

async fn drop_saved_capability(bridge: &BridgeClient, token_hex: &str) -> Result<(), String> {
    let token = hex_decode(token_hex)?;
    let mut request = bridge.sandstorm_api.drop_request();
    request.get().set_token(&token);
    request
        .send()
        .promise
        .await
        .map_err(|err| format!("SandstormApi.drop() failed: {err}"))?;
    Ok(())
}

async fn drop_saved_capability_best_effort(token: String) {
    let result =
        run_bridge_task(move |bridge| async move { drop_saved_capability(&bridge, &token).await })
            .await;

    if let Err(err) = result {
        eprintln!("failed to drop superseded saved capability: {err}");
    }
}

async fn restore_saved_outbound_session(
    bridge: &BridgeClient,
    token_hex: &str,
) -> Result<outbound::Client, String> {
    let token = hex_decode(token_hex)?;
    let mut request = bridge.sandstorm_api.restore_request();
    request.get().set_token(&token);
    let response = request
        .send()
        .promise
        .await
        .map_err(|err| format!("SandstormApi.restore() failed: {err}"))?;
    response
        .get()
        .map_err(|err| format!("failed to decode restore() response: {err}"))?
        .get_cap()
        .get_as_capability::<outbound::Client>()
        .map_err(|err| format!("saved capability is not a usable OutboundHttpSession: {err}"))
}

fn provider_request_headers(provider: &ProviderSettings) -> Result<Vec<(String, String)>, String> {
    for value in [&provider.organization, &provider.project] {
        if value.len() > 256 || !value.bytes().all(|byte| (33..=126).contains(&byte)) {
            return Err("Organization and project IDs must be at most 256 printable characters without spaces.".into());
        }
    }
    if normalize_base_url(&provider.base_url)? != "https://api.openai.com/v1" {
        return Ok(Vec::new());
    }
    Ok([
        ("openai-organization", &provider.organization),
        ("openai-project", &provider.project),
    ]
    .into_iter()
    .filter(|(_, value)| !value.is_empty())
    .map(|(name, value)| (name.to_owned(), value.clone()))
    .collect())
}

async fn send_provider_request(
    session: outbound::Client,
    provider_path: &str,
    body: Vec<u8>,
    provider_headers: Vec<(String, String)>,
) -> Result<OutgoingResponse, String> {
    let (head_tx, head_rx) = tokio::sync::oneshot::channel();
    let (body_tx, mut body_rx) = tokio::sync::mpsc::channel(1);
    let mut headers = Some(head_tx);
    let send = send_streaming_provider_request(
        session,
        provider_path,
        body,
        provider_headers,
        &mut headers,
        body_tx,
    );
    let collect = async {
        let mut response = head_rx.await.map_err(|_| "Provider headers were lost")??;
        while let Some(chunk) = body_rx.recv().await {
            let chunk = chunk.map_err(|err| err.to_string())?;
            if response.body.len() + chunk.len() > 16 * 1024 * 1024 {
                return Err("Provider response exceeds the 16 MiB buffered limit".to_string());
            }
            response.body.extend_from_slice(&chunk);
        }
        Ok::<_, String>(response)
    };
    let (_, response) = futures_util::try_join!(send, collect)?;
    Ok(response)
}

const API_RESPONSE_HEADERS: &[&str] = &[
    "retry-after",
    "x-request-id",
    "x-ratelimit-limit-requests",
    "x-ratelimit-limit-tokens",
    "x-ratelimit-remaining-requests",
    "x-ratelimit-remaining-tokens",
    "x-ratelimit-reset-requests",
    "x-ratelimit-reset-tokens",
    "openai-processing-ms",
    "openai-version",
];

fn decode_outbound_response(
    response: outbound::response::Reader<'_>,
) -> capnp::Result<OutgoingResponse> {
    let status = StatusCode::from_u16(response.get_status_code())
        .map_err(|_| capnp::Error::failed("Invalid provider status".into()))?;
    if status.is_redirection() {
        return Err(capnp::Error::failed(
            "Provider redirected the request. Reconnect to the intended provider URL.".into(),
        ));
    }
    let mut headers = HeaderMap::new();
    for header in response.get_headers()? {
        let name = header.get_name()?.to_str()?.to_ascii_lowercase();
        if API_RESPONSE_HEADERS.contains(&name.as_str())
            || ["content-type", "content-encoding", "content-language"].contains(&name.as_str())
        {
            let name = axum::http::HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| capnp::Error::failed("Invalid response header name".into()))?;
            let value = HeaderValue::from_bytes(header.get_value()?.as_bytes())
                .map_err(|_| capnp::Error::failed("Invalid response header value".into()))?;
            headers.append(name, value);
        }
    }
    Ok(OutgoingResponse {
        status,
        headers,
        body: Vec::new(),
    })
}

fn validate_stream_option(payload: &Value) -> Result<(), AppError> {
    match payload.get("stream") {
        None | Some(Value::Bool(_)) => Ok(()),
        Some(_) => Err(AppError::new(
            StatusCode::BAD_REQUEST,
            "stream must be a boolean.",
        )),
    }
}

fn migrate_managed_credentials(state: &mut PersistedState) -> Option<String> {
    let legacy_token = if !state.network.managed_credentials || !state.network.outbound_http {
        clear_saved_network(&mut state.network)
    } else {
        None
    };
    state.network.managed_credentials = true;
    state.network.outbound_http = true;
    state.notes.network_capability_warning = "Sandstorm holds the provider credential. New connections request GET and POST access to the approved base URL; it does not impose a spending limit.".into();
    legacy_token
}

fn init_localized_text(mut builder: util_capnp::localized_text::Builder<'_>, text: &str) {
    builder.set_default_text(text);
    builder.init_localizations(0);
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut value = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut value, "{byte:02x}");
    }
    value
}

fn hex_decode(value: &str) -> Result<Vec<u8>, String> {
    if !value.len().is_multiple_of(2) {
        return Err("saved capability token is not valid hex".to_string());
    }
    let mut bytes = Vec::with_capacity(value.len() / 2);
    let chars = value.as_bytes().chunks(2);
    for chunk in chars {
        let text = std::str::from_utf8(chunk)
            .map_err(|err| format!("saved capability token is not valid utf-8 hex: {err}"))?;
        let byte = u8::from_str_radix(text, 16)
            .map_err(|err| format!("saved capability token contains invalid hex: {err}"))?;
        bytes.push(byte);
    }
    Ok(bytes)
}

fn internal_error(message: impl Into<String>) -> AppError {
    AppError::new(StatusCode::INTERNAL_SERVER_ERROR, message)
}

fn bad_gateway_error(message: String) -> AppError {
    if message.contains("no such token") {
        return AppError::new(
            StatusCode::PRECONDITION_FAILED,
            "Saved API capability is no longer valid. Reconnect the upstream provider capability.",
        );
    }
    AppError::new(StatusCode::BAD_GATEWAY, message)
}

async fn log_http_request(request: axum::extract::Request, next: Next) -> AxumResponse {
    let method = request.method().clone();
    let path = request.uri().path().to_string();
    let started = std::time::Instant::now();
    let response = next.run(request).await;
    eprintln!(
        "http {} {} -> {} ({} ms)",
        method,
        path,
        response.status().as_u16(),
        started.elapsed().as_millis()
    );
    response
}

struct OutgoingResponse {
    status: StatusCode,
    headers: HeaderMap,
    body: Vec<u8>,
}

#[cfg(test)]
mod model_tests {
    use super::*;

    #[test]
    fn json_and_sse_report_the_same_final_usage_once() {
        let response = json!({"status": "completed", "model": "test-model", "usage": {
            "input_tokens": 100, "output_tokens": 30, "total_tokens": 130,
            "input_tokens_details": {"cached_tokens": 80},
            "output_tokens_details": {"reasoning_tokens": 20}
        }});
        let event = json!({"type": "response.completed", "response": response});
        let stream = format!(
            ": keepalive\r\nevent: response.created\r\ndata: {{\"type\":\"response.created\",\"response\":{{\"usage\":null}}}}\r\n\r\n\
             event: response.completed\r\ndata: {event}\r\n\r\ndata: [DONE]\r\n\r\n"
        );
        for parsed in [
            response_metadata(&serde_json::to_vec(&response).unwrap(), "application/json"),
            response_metadata(stream.as_bytes(), "text/event-stream; charset=utf-8"),
        ] {
            let parsed = parsed.unwrap();
            assert_eq!(parsed, response);
            let usage = normalize_usage(&parsed);
            assert!(usage.reported);
            assert_eq!(usage.prompt_tokens, 100);
            assert_eq!(usage.completion_tokens, 30);
            // Cached input and reasoning are subsets, not extra tokens to add.
            assert_eq!(usage.total_tokens, 130);
        }
    }

    #[test]
    fn missing_usage_and_truncated_streams_are_not_zero_usage_successes() {
        for payload in [json!({}), json!({"usage": null}), json!({"usage": {}})] {
            assert!(!normalize_usage(&payload).reported);
        }
        let zero = normalize_usage(&json!({"usage": {"input_tokens": 0, "output_tokens": 0}}));
        assert!(zero.reported);
        assert_eq!(zero.total_tokens, 0);
        for stream in [
            "data: {\"type\":\"response.created\",\"response\":{}}\n\n",
            "data: {broken\n\n",
            "data: {\"type\":\"error\",\"message\":\"failed\"}\n\n",
        ] {
            let parsed = response_metadata(stream.as_bytes(), "text/event-stream");
            assert!(!provider_response_succeeded(
                StatusCode::OK,
                parsed.as_ref()
            ));
            assert!(!normalize_usage(&parsed.unwrap()).reported);
        }
        for status in ["incomplete", "failed"] {
            let event = json!({"type": format!("response.{status}"), "response": {
                "status": status, "usage": {"input_tokens": 10, "output_tokens": 3}
            }});
            let parsed =
                response_metadata(format!("data: {event}\n\n").as_bytes(), "text/event-stream")
                    .unwrap();
            assert!(!provider_response_succeeded(StatusCode::OK, Some(&parsed)));
            assert_eq!(normalize_usage(&parsed).total_tokens, 13);
        }
    }

    #[test]
    fn totals_distinguish_verified_usage_from_old_logs() {
        let old_entry = json!({
            "id": "old", "timestamp": "", "provider": "openai", "model": "test",
            "status": "success", "path": "/responses", "latency": 1,
            "usage": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 50},
            "cost": 0.0
        });
        let old: RequestLogEntry = serde_json::from_value(old_entry).unwrap();
        assert!(!old.usage.reported);
        let mut current = old.clone();
        current.usage =
            normalize_usage(&json!({"usage": {"input_tokens": 100, "output_tokens": 30}}));
        current.cost_estimate = Some(pricing::estimate(
            "https://api.openai.com/v1/",
            "gpt-4.1-mini",
            None,
            Some(&json!({"usage": {"input_tokens": 100, "output_tokens": 30}})),
        ));
        // Old placeholder `cost: 0` values must not become real zero estimates.
        assert!(old.cost_estimate.is_none());
        let saved = serde_json::to_vec(&current).unwrap();
        let current: RequestLogEntry = serde_json::from_slice(&saved).unwrap();
        assert_eq!(
            current.cost_estimate.as_ref().unwrap().pricing_date,
            "2026-09-30"
        );
        let totals = request_totals(&[old, current]);
        assert_eq!(totals.requests, 2);
        assert_eq!(totals.usage_missing, 1);
        assert_eq!(totals.total_tokens, 130);
        assert_eq!(totals.prompt_tokens, 100);
        assert_eq!(totals.completion_tokens, 30);
        assert_eq!(totals.cost_missing, 1);
        assert!((totals.estimated_cost - 0.000088).abs() < 1e-12);
    }

    #[test]
    fn test_chat_uses_stateless_responses_with_model_fallback() {
        for model in [None, Some(""), Some("  "), Some("chosen-model")] {
            let payload = TestChatPayload {
                model: model.map(str::to_string),
                input: "Hello".to_string(),
                instructions: "Be concise".to_string(),
            };
            let body = test_chat_request(payload, "default-model");
            assert_eq!(
                body,
                json!({
                    "model": model.filter(|m| !m.trim().is_empty()).unwrap_or("default-model"),
                    "input": "Hello", "instructions": "Be concise",
                    "store": false, "stream": false,
                })
            );
        }
    }

    #[test]
    fn responses_items_and_options_survive_default_model_insertion() {
        let mut payload = json!({
            "input": [
                {"type": "reasoning", "id": "rs_1", "encrypted_content": "opaque", "summary": []},
                {"type": "function_call", "call_id": "call_1", "name": "lookup", "arguments": "{}"},
                {"type": "function_call_output", "call_id": "call_1", "output": "found"}
            ],
            "store": false, "stream": true,
            "text": {"format": {"type": "json_object"}}
        });
        let original = payload.clone();
        apply_default_model(&mut payload, "default-model").unwrap();
        assert_eq!(
            payload.as_object_mut().unwrap().remove("model"),
            Some(json!("default-model"))
        );
        assert_eq!(payload, original);
    }

    #[test]
    fn usage_maps_responses_tokens_to_request_log_fields() {
        for usage in [
            json!({"input_tokens": 12, "output_tokens": 8, "total_tokens": 20}),
            json!({"input_tokens": 12, "output_tokens": 8}),
        ] {
            let normalized = normalize_usage(&json!({"usage": usage}));
            assert_eq!(normalized.prompt_tokens, 12);
            assert_eq!(normalized.completion_tokens, 8);
            assert_eq!(normalized.total_tokens, 20);
        }
        assert_eq!(normalize_usage(&json!({"usage": null})).total_tokens, 0);
    }

    #[test]
    fn unsuccessful_generations_are_not_logged_as_successes() {
        for status in ["failed", "incomplete", "cancelled"] {
            assert!(!provider_response_succeeded(
                StatusCode::OK,
                Some(&json!({"status": status}))
            ));
        }
        assert!(!provider_response_succeeded(
            StatusCode::OK,
            Some(&json!({"error": {"message": "failed"}}))
        ));
        assert!(!provider_response_succeeded(
            StatusCode::TOO_MANY_REQUESTS,
            None
        ));
        assert!(provider_response_succeeded(
            StatusCode::OK,
            Some(&json!({"status": "completed", "error": null}))
        ));
    }

    #[test]
    fn missing_null_and_blank_models_use_the_default_in_the_forwarded_body() {
        for mut payload in [
            json!({"input": "hello", "stream": true}),
            json!({"model": null, "input": "hello", "stream": true}),
            json!({"model": "  ", "input": "hello", "stream": true}),
        ] {
            let model = apply_default_model(&mut payload, "gpt-6-luna").unwrap();
            assert_eq!(model, "gpt-6-luna");
            let forwarded: Value =
                serde_json::from_slice(&serde_json::to_vec(&payload).unwrap()).unwrap();
            assert_eq!(forwarded["model"], "gpt-6-luna");
            assert_eq!(forwarded["input"], "hello");
            assert_eq!(forwarded["stream"], true);
        }
    }

    #[test]
    fn explicit_model_is_preserved() {
        let mut payload = json!({"model": "chosen-model", "input": "hello"});
        assert_eq!(
            apply_default_model(&mut payload, "gpt-6-luna").unwrap(),
            "chosen-model"
        );
        assert_eq!(payload, json!({"model": "chosen-model", "input": "hello"}));
    }

    #[test]
    fn invalid_body_or_model_is_rejected() {
        for mut payload in [json!([]), json!(null), json!({"model": 42})] {
            assert!(apply_default_model(&mut payload, "gpt-6-luna").is_err());
        }
    }
}

#[cfg(test)]
mod managed_api_tests {
    use super::*;

    #[test]
    fn powerbox_requests_bearer_outbound_session_at_the_normalized_base() {
        let query = powerbox_query_for_outbound_session("https://api.openai.com/v1/").unwrap();
        let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(query)
            .unwrap();
        let message =
            capnp::serialize_packed::read_message(&mut bytes.as_slice(), Default::default())
                .unwrap();
        let descriptor = message
            .get_root::<powerbox_capnp::powerbox_descriptor::Reader>()
            .unwrap();
        let tags = descriptor.get_tags().unwrap();
        assert_eq!(tags.len(), 1);
        let tag = tags.get(0);
        assert_eq!(tag.get_id(), outbound::Client::TYPE_ID);
        let hint = tag
            .get_value()
            .get_as::<outbound::powerbox_tag::Reader>()
            .unwrap();
        assert_eq!(hint.get_base_url().unwrap(), "https://api.openai.com/v1");
        let verbs = hint.get_methods().unwrap();
        assert_eq!(verbs.len(), 2);
        assert_eq!(verbs.get(0).unwrap(), outbound::Method::Get);
        assert_eq!(verbs.get(1).unwrap(), outbound::Method::Post);
        let methods = hint.get_authentication_methods().unwrap();
        assert_eq!(methods.len(), 1);
        assert_eq!(
            methods.get(0).get_kind().unwrap(),
            outbound::powerbox_tag::authentication_method::Kind::Bearer
        );
    }

    #[test]
    fn upgrade_removes_legacy_credentials_and_requires_a_new_grant() {
        let mut old = serde_json::to_value(PersistedState::default()).unwrap();
        old["provider"]["api_key"] = json!("legacy-secret");
        old["provider"]["organization"] = json!("legacy-org");
        old["provider"]["project"] = json!("legacy-project");
        old["network"]
            .as_object_mut()
            .unwrap()
            .remove("managed_credentials");
        old["network"]["saved_token"] = json!("legacy-grant");
        let mut state: PersistedState = serde_json::from_value(old).unwrap();
        assert_eq!(
            migrate_managed_credentials(&mut state).as_deref(),
            Some("legacy-grant")
        );
        assert!(state.network.saved_token.is_empty());
        let serialized = serde_json::to_string(&state).unwrap();
        assert!(!serialized.contains("legacy-secret"));
        assert_eq!(state.provider.organization, "legacy-org");
        assert!(!serialized.contains("api_key"));
        state.network.saved_token = "new-grant".into();
        assert_eq!(migrate_managed_credentials(&mut state), None);
        assert_eq!(state.network.saved_token, "new-grant");
    }

    #[test]
    fn legacy_secret_settings_and_invalid_stream_options_are_rejected() {
        for field in ["apiKey"] {
            let mut provider = serde_json::Map::new();
            provider.insert(field.into(), json!("value"));
            assert!(
                serde_json::from_value::<SettingsPayload>(json!({"provider": provider})).is_err()
            );
        }
        assert!(validate_stream_option(&json!({"stream": true})).is_ok());
        assert!(validate_stream_option(&json!({"stream": "true"})).is_err());
        assert!(validate_stream_option(&json!({"stream": false})).is_ok());
        assert!(validate_stream_option(&json!({})).is_ok());
    }

    #[test]
    fn provider_metadata_is_validated_and_only_sent_to_the_openai_endpoint() {
        let mut provider = PersistedState::default().provider;
        provider.organization = "org-1".into();
        provider.project = "proj-1".into();
        let headers = provider_request_headers(&provider).unwrap();
        assert_eq!(headers.len(), 2);
        assert_eq!(headers[0], ("openai-organization".into(), "org-1".into()));
        provider.base_url = "https://other.example/v1".into();
        assert!(provider_request_headers(&provider).unwrap().is_empty());
        provider.project = "bad\r\nheader".into();
        assert!(provider_request_headers(&provider).is_err());
    }

    #[test]
    fn changing_destination_discards_the_old_capability() {
        let mut state = PersistedState::default();
        state.network.saved_token = "saved".into();
        state.network.base_url = "https://api.openai.com/v1".into();
        let mut dropped = None;
        let payload =
            serde_json::from_value(json!({"provider": {"baseUrl": "https://other.example/api"}}))
                .unwrap();
        apply_settings_payload(&mut state, payload, &mut dropped).unwrap();
        assert_eq!(dropped.as_deref(), Some("saved"));
        assert!(state.network.saved_token.is_empty());
    }

    #[test]
    fn upgrading_an_api_session_grant_requires_reconnection() {
        let mut state = PersistedState::default();
        state.network.outbound_http = false;
        state.network.saved_token = "old-api-grant".into();
        assert_eq!(
            migrate_managed_credentials(&mut state).as_deref(),
            Some("old-api-grant")
        );
        assert!(state.network.saved_token.is_empty());
        assert!(state.network.outbound_http);
    }

    #[test]
    fn outbound_status_and_operational_headers_are_preserved() {
        for status in [200, 401, 403, 429, 500, 502, 503, 504, 529] {
            let mut message = capnp::message::Builder::new_default();
            let mut response = message.init_root::<outbound::response::Builder>();
            response.set_status_code(status);
            let mut headers = response.reborrow().init_headers(4);
            for (i, (name, value)) in [
                ("Content-Type", "application/json"),
                ("Retry-After", "10"),
                ("Set-Cookie", "secret"),
                ("Content-Security-Policy", "unsafe"),
            ]
            .iter()
            .enumerate()
            {
                let mut h = headers.reborrow().get(i as u32);
                h.set_name(*name);
                h.set_value(*value);
            }
            let decoded = decode_outbound_response(response.reborrow_as_reader()).unwrap();
            assert_eq!(decoded.status.as_u16(), status);
            assert_eq!(decoded.headers[CONTENT_TYPE], "application/json");
            assert_eq!(decoded.headers["retry-after"], "10");
            assert!(!decoded.headers.contains_key("set-cookie"));
            assert!(!decoded.headers.contains_key("content-security-policy"));
            response.set_status_code(307);
            assert!(decode_outbound_response(response.reborrow_as_reader()).is_err());
        }
    }
}

fn record_provider_response(
    state: &PersistedState,
    provider_path: &str,
    requested_model: &str,
    requested_tier: Option<&str>,
    started: std::time::Instant,
    status: StatusCode,
    parsed: Option<Value>,
) -> Result<(), String> {
    let usage = parsed.as_ref().map(normalize_usage).unwrap_or_default();
    let cost_estimate = Some(pricing::estimate(
        &state.provider.base_url,
        requested_model,
        requested_tier,
        parsed.as_ref(),
    ));

    let entry = RequestLogEntry {
        id: format!(
            "log-{}",
            Utc::now().timestamp_nanos_opt().unwrap_or_default()
        ),
        timestamp: Utc::now().to_rfc3339(),
        provider: provider_label(&state.provider.base_url),
        model: parsed
            .as_ref()
            .and_then(|value| value.get("model"))
            .and_then(Value::as_str)
            .unwrap_or(requested_model)
            .to_string(),
        status: if provider_response_succeeded(status, parsed.as_ref()) {
            "success".to_string()
        } else {
            "error".to_string()
        },
        path: provider_path.to_string(),
        latency: started.elapsed().as_millis() as u64,
        usage,
        cost_estimate,
    };
    append_request_log(entry)
}

// Bound both transport buffering and the event retained for accounting. The bytes sent to the
// client are never rewritten or discarded; oversized metadata is simply left unpriced.
#[derive(Default)]
struct SseMetadata {
    event: Vec<u8>,
    oversized: bool,
    newline: bool,
    after_cr: bool,
    terminal: Option<Value>,
}
impl SseMetadata {
    fn push(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            if byte == b'\n' && self.after_cr {
                self.after_cr = false;
                continue;
            }
            self.after_cr = byte == b'\r';
            let byte = if self.after_cr { b'\n' } else { byte };
            if !self.oversized {
                self.event.push(byte);
                if self.event.len() > 1024 * 1024 {
                    self.event.clear();
                    self.oversized = true;
                }
            }
            if byte == b'\n' && self.newline {
                if self.oversized {
                    self.terminal = None;
                } else if let Some(value) = response_metadata(&self.event, "text/event-stream") {
                    if value.get("status").and_then(Value::as_str) != Some("incomplete")
                        || value.get("usage").is_some()
                        || value.get("id").is_some()
                    {
                        self.terminal = Some(value);
                    }
                }
                self.event.clear();
                self.oversized = false;
            }
            self.newline = byte == b'\n';
        }
    }
}

type BodySender = tokio::sync::mpsc::Sender<Result<Vec<u8>, std::io::Error>>;
type HeaderSender = tokio::sync::oneshot::Sender<Result<OutgoingResponse, String>>;
type StreamCompletion = tokio::sync::oneshot::Sender<Result<Option<Value>, String>>;

struct ProviderBodyStream {
    body: BodySender,
    completed: std::cell::RefCell<Option<StreamCompletion>>,
    metadata: std::cell::RefCell<SseMetadata>,
}
impl Drop for ProviderBodyStream {
    fn drop(&mut self) {
        if let Some(completed) = self.completed.get_mut().take() {
            let _ = completed.send(Err("Provider response stream ended without done().".into()));
        }
    }
}
impl util_capnp::byte_stream::Server for ProviderBodyStream {
    async fn write(
        self: capnp::capability::Rc<Self>,
        params: util_capnp::byte_stream::WriteParams,
        _results: util_capnp::byte_stream::WriteResults,
    ) -> capnp::Result<()> {
        if self.completed.borrow().is_none() {
            return Err(capnp::Error::failed(
                "Write after stream completion.".into(),
            ));
        }
        let bytes = params.get()?.get_data()?.to_vec();
        self.metadata.borrow_mut().push(&bytes);
        self.body
            .send(Ok(bytes))
            .await
            .map_err(|_| capnp::Error::disconnected("Response consumer disconnected.".into()))
    }
    async fn done(
        self: capnp::capability::Rc<Self>,
        _params: util_capnp::byte_stream::DoneParams,
        _results: util_capnp::byte_stream::DoneResults,
    ) -> capnp::Result<()> {
        if let Some(completed) = self.completed.borrow_mut().take() {
            let metadata = self
                .metadata
                .borrow_mut()
                .terminal
                .take()
                .or_else(|| Some(json!({"status": "incomplete"})));
            let _ = completed.send(Ok(metadata));
        }
        Ok(())
    }
    async fn expect_size(
        self: capnp::capability::Rc<Self>,
        _params: util_capnp::byte_stream::ExpectSizeParams,
        _results: util_capnp::byte_stream::ExpectSizeResults,
    ) -> capnp::Result<()> {
        Ok(())
    }
}

async fn send_streaming_provider_request(
    session: outbound::Client,
    provider_path: &str,
    body: Vec<u8>,
    provider_headers: Vec<(String, String)>,
    headers: &mut Option<HeaderSender>,
    sender: BodySender,
) -> Result<(StatusCode, Option<Value>), String> {
    let (completed, completion) = tokio::sync::oneshot::channel();
    let sink: util_capnp::byte_stream::Client = capnp_rpc::new_client(ProviderBodyStream {
        body: sender.clone(),
        completed: std::cell::RefCell::new(Some(completed)),
        metadata: Default::default(),
    });
    let mut request = session.request_streaming_request();
    {
        let mut params = request.get();
        params.set_method(outbound::Method::Post);
        params.set_path(provider_path.trim_start_matches('/'));
        params.set_response_stream(sink);
        let mut fields = provider_headers;
        fields.push(("content-type".into(), "application/json".into()));
        fields.push((
            "accept".into(),
            "text/event-stream, application/json".into(),
        ));
        let mut target = params.init_headers(fields.len() as u32);
        for (i, (name, value)) in fields.iter().enumerate() {
            let mut field = target.reborrow().get(i as u32);
            field.set_name(name);
            field.set_value(value);
        }
    }
    let response = request
        .send()
        .promise
        .await
        .map_err(|err| err.to_string())?;
    let stream = response
        .get()
        .and_then(|r| r.get_request_stream())
        .map_err(|err| err.to_string())?;
    // Retain this capability through response completion. Dropping the future releases it
    // and cancels the upstream request, including when the downstream client disconnects.
    let upload_stream: util_capnp::byte_stream::Client = stream.clone().cast_to();
    let mut size = upload_stream.expect_size_request();
    size.get().set_size(body.len() as u64);
    size.send().promise.await.map_err(|err| err.to_string())?;
    let upload = async {
        for chunk in body.chunks(1024 * 1024) {
            let mut write = upload_stream.write_request();
            write.get().set_data(chunk);
            write.send().promise.await.map_err(|err| err.to_string())?;
        }
        upload_stream
            .done_request()
            .send()
            .promise
            .await
            .map_err(|err| err.to_string())?;
        Ok::<_, String>(())
    };
    let receive = async {
        let response = stream
            .get_response_request()
            .send()
            .promise
            .await
            .map_err(|err| err.to_string())?;
        let decoded = decode_outbound_response(response.get().map_err(|err| err.to_string())?)
            .map_err(|err| err.to_string())?;
        let status = decoded.status;
        headers
            .take()
            .ok_or("Response headers already sent")?
            .send(Ok(decoded))
            .map_err(|_| "Response consumer disconnected")?;
        let result = completion
            .await
            .map_err(|_| "Response stream completion was lost")?;
        Ok::<_, String>((status, result?))
    };
    let ((), result) = futures_util::try_join!(upload, receive)?;
    Ok(result)
}

async fn proxy_streaming_request(
    state: PersistedState,
    provider_path: &'static str,
    payload: Value,
    requested_model: String,
    requested_tier: Option<String>,
    started: std::time::Instant,
) -> Result<Response<Body>, AppError> {
    let (header_tx, header_rx) = tokio::sync::oneshot::channel();
    let provider_headers = provider_request_headers(&state.provider).map_err(bad_gateway_error)?;
    let (body_tx, body_rx) = tokio::sync::mpsc::channel(1);
    tokio::spawn(async move {
        let token = state.network.saved_token.clone();
        let error_sender = body_tx.clone();
        let result = run_local_task(move || async move {
            let mut headers = Some(header_tx);
            let disconnected = body_tx.clone();
            let headers_ref = &mut headers;
            let result = tokio::select! {
                result = with_bridge_client(|bridge| async move {
                    let session = restore_saved_outbound_session(&bridge, &token).await?;
                    let body = serde_json::to_vec(&payload).map_err(|err| err.to_string())?;
                    send_streaming_provider_request(session, provider_path, body, provider_headers, headers_ref, body_tx).await
                }) => result,
                _ = disconnected.closed() => Err("Response consumer disconnected.".into()),
            };
            if let Err(error) = &result {
                if let Some(headers) = headers.take() { let _ = headers.send(Err(error.clone())); }
            }
            result
        }).await;
        let (status, metadata) = match result {
            Ok(result) => result,
            Err(error) => {
                let _ = error_sender.send(Err(std::io::Error::other(error))).await;
                (
                    StatusCode::BAD_GATEWAY,
                    Some(json!({"status": "incomplete"})),
                )
            }
        };
        if let Err(error) = record_provider_response(
            &state,
            provider_path,
            &requested_model,
            requested_tier.as_deref(),
            started,
            status,
            metadata,
        ) {
            eprintln!("failed to record streaming request: {error}");
        }
    });
    let response = header_rx
        .await
        .map_err(|_| bad_gateway_error("Provider response task stopped".into()))?
        .map_err(bad_gateway_error)?;
    let stream = futures_util::stream::unfold(body_rx, |mut receiver| async move {
        receiver.recv().await.map(|chunk| (chunk, receiver))
    });
    let mut outgoing = Response::builder().status(response.status);
    for (name, value) in &response.headers {
        outgoing = outgoing.header(name, value);
    }
    outgoing
        .body(Body::from_stream(stream))
        .map_err(|err| internal_error(format!("failed to build streaming response: {err}")))
}

#[cfg(test)]
mod streaming_tests {
    use super::*;
    use std::cell::{Cell, RefCell};
    use std::rc::Rc;

    struct Lifetime {
        mode: &'static str,
        task: RefCell<Option<tokio::task::JoinHandle<()>>>,
        dropped: Rc<Cell<bool>>,
    }
    impl util_capnp::byte_stream::Server for Lifetime {
        async fn expect_size(
            self: capnp::capability::Rc<Self>,
            params: util_capnp::byte_stream::ExpectSizeParams,
            _results: util_capnp::byte_stream::ExpectSizeResults,
        ) -> capnp::Result<()> {
            assert_eq!(params.get()?.get_size(), 2);
            Ok(())
        }
        async fn write(
            self: capnp::capability::Rc<Self>,
            params: util_capnp::byte_stream::WriteParams,
            _results: util_capnp::byte_stream::WriteResults,
        ) -> capnp::Result<()> {
            assert_eq!(params.get()?.get_data()?, b"{}");
            Ok(())
        }
        async fn done(
            self: capnp::capability::Rc<Self>,
            _params: util_capnp::byte_stream::DoneParams,
            _results: util_capnp::byte_stream::DoneResults,
        ) -> capnp::Result<()> {
            Ok(())
        }
    }
    impl outbound::request_stream::Server for Lifetime {
        async fn get_response(
            self: capnp::capability::Rc<Self>,
            _params: outbound::request_stream::GetResponseParams,
            mut results: outbound::request_stream::GetResponseResults,
        ) -> capnp::Result<()> {
            let mut response = results.get();
            response.set_status_code(if self.mode == "json-error" { 429 } else { 200 });
            let mut headers = response.init_headers(1);
            let mut h = headers.reborrow().get(0);
            h.set_name("content-type");
            h.set_value(if self.mode.starts_with("json") {
                "application/json"
            } else {
                "text/event-stream"
            });
            Ok(())
        }
    }
    impl Drop for Lifetime {
        fn drop(&mut self) {
            self.dropped.set(true);
            if let Some(task) = self.task.get_mut().take() {
                task.abort();
            }
        }
    }
    struct StreamingProvider {
        mode: &'static str,
        dropped: Rc<Cell<bool>>,
    }
    impl outbound::Server for StreamingProvider {
        async fn request_streaming(
            self: capnp::capability::Rc<Self>,
            params: outbound::RequestStreamingParams,
            mut results: outbound::RequestStreamingResults,
        ) -> capnp::Result<()> {
            let params = params.get()?;
            assert_eq!(params.get_path()?, "responses");
            assert_eq!(params.get_method()?, outbound::Method::Post);
            assert_eq!(params.get_headers()?.len(), 2);
            for header in params.get_headers()? {
                assert_ne!(header.get_name()?, "authorization");
            }
            let sink = params.get_response_stream()?;
            let mode = self.mode;
            let task = tokio::task::spawn_local(async move {
                if mode.starts_with("json") {
                    let mut write = sink.write_request();
                    write.get().set_data(if mode == "json-error" {
                        b"{\"error\":\"limited\"}"
                    } else {
                        b"{\"status\":\"completed\"}"
                    });
                    if write.send().promise.await.is_ok() {
                        let _ = sink.done_request().send().promise.await;
                    }
                    return;
                }
                for chunk in [b"data: {\"type\":\"response.output_text.delta\"}\n\n".as_slice(),
                    b"data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":2,\"output_tokens\":3}}}\n\n"] {
                    if mode == "no-terminal" && chunk.windows(18).any(|w| w == b"response.completed") { continue; }
                    let mut write = sink.write_request();
                    write.get().set_data(chunk);
                    if write.send().promise.await.is_err() { return; }
                }
                if mode == "hold" {
                    std::future::pending::<()>().await;
                }
                if mode == "success" || mode == "no-terminal" {
                    let _ = sink.done_request().send().promise.await;
                }
            });
            let handle: outbound::request_stream::Client = capnp_rpc::new_client(Lifetime {
                mode,
                task: RefCell::new(Some(task)),
                dropped: self.dropped.clone(),
            });
            results.get().set_request_stream(handle);
            Ok(())
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn buffered_json_and_errors_use_outbound_streams() {
        LocalSet::new()
            .run_until(async {
                for mode in ["json", "json-error"] {
                    let dropped = Rc::new(Cell::new(false));
                    let session = capnp_rpc::new_client(StreamingProvider {
                        mode,
                        dropped: dropped.clone(),
                    });
                    let response =
                        send_provider_request(session, "/responses", b"{}".to_vec(), Vec::new())
                            .await
                            .unwrap();
                    assert_eq!(
                        response.status.as_u16(),
                        if mode == "json-error" { 429 } else { 200 }
                    );
                    assert_eq!(response.headers[CONTENT_TYPE], "application/json");
                    let body: Value = serde_json::from_slice(&response.body).unwrap();
                    if mode == "json-error" {
                        assert_eq!(body["error"], "limited");
                    } else {
                        assert_eq!(body["status"], "completed");
                    }
                    assert!(dropped.get());
                }
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn streaming_rpc_delivers_headers_with_bounded_backpressure_and_requires_done() {
        LocalSet::new()
            .run_until(async {
                for mode in ["success", "truncated", "hold", "no-terminal"] {
                    let dropped = Rc::new(Cell::new(false));
                    let session = capnp_rpc::new_client(StreamingProvider {
                        mode,
                        dropped: dropped.clone(),
                    });
                    let (head_tx, head_rx) = tokio::sync::oneshot::channel();
                    let (body_tx, mut body_rx) = tokio::sync::mpsc::channel(1);
                    let task = tokio::task::spawn_local(async move {
                        send_streaming_provider_request(
                            session,
                            "/responses",
                            b"{}".to_vec(),
                            Vec::new(),
                            &mut Some(head_tx),
                            body_tx,
                        )
                        .await
                    });
                    let head = head_rx.await.unwrap().unwrap();
                    assert_eq!(head.headers[CONTENT_TYPE], "text/event-stream");
                    assert_eq!(head.status, StatusCode::OK);
                    tokio::task::yield_now().await;
                    assert!(
                        mode == "no-terminal" || !task.is_finished(),
                        "second write must wait for the body consumer"
                    );
                    if mode == "hold" {
                        task.abort();
                        let _ = task.await;
                    } else {
                        let first = body_rx.recv().await.unwrap().unwrap();
                        assert!(first.starts_with(b"data:"));
                        if mode != "no-terminal" {
                            let second = body_rx.recv().await.unwrap().unwrap();
                            assert!(second.ends_with(b"\n\n"));
                        }
                        let result = task.await.unwrap();
                        if mode == "success" {
                            let (_, metadata) = result.unwrap();
                            assert_eq!(metadata.unwrap()["usage"]["input_tokens"], 2);
                        } else if mode == "no-terminal" {
                            assert_eq!(result.unwrap().1.unwrap()["status"], "incomplete");
                        } else {
                            assert!(result.is_err());
                        }
                    }
                    tokio::task::yield_now().await;
                    assert!(dropped.get(), "stream lifetime handle was not released");
                }
            })
            .await;
    }

    #[test]
    fn metadata_handles_split_utf8_crlf_and_bounds_oversized_events() {
        let event = b"data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"model\":\"m\",\"usage\":{\"input_tokens\":7}}}\r\n\r\n";
        for size in 1..event.len() {
            let mut metadata = SseMetadata::default();
            for chunk in event.chunks(size) {
                metadata.push(chunk);
            }
            assert_eq!(metadata.terminal.unwrap()["usage"]["input_tokens"], 7);
        }
        let mut metadata = SseMetadata::default();
        metadata.push(&vec![b'x'; 2 * 1024 * 1024]);
        assert!(metadata.event.len() <= 1024 * 1024);
        metadata.push(b"\n\n");
        assert!(metadata.terminal.is_none());
        metadata.push(event);
        assert!(metadata.terminal.is_some());
    }
}
