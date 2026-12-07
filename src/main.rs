use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use axum::body::Body;
use axum::extract::State;
#[cfg(test)]
use axum::http::header::CONTENT_TYPE;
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

mod conversation;
mod pricing;
capnp::generated_code!(pub mod conversation_capnp);
capnp::generated_code!(pub mod gateway_capnp);

const PORT: u16 = 8000;
const DEFAULT_APP_ROOT: &str = "/opt/app";
const DATA_DIR: &str = "/var/llm-gateway";
const APP_STATE_PATH: &str = "/var/llm-gateway/app-state.json";
const REQUEST_LOG_PATH: &str = "/var/llm-gateway/request-log.json";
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

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Authentication {
    #[default]
    Bearer,
    None,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ProviderSettings {
    #[serde(default)]
    authentication: Authentication,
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
    authentication: Authentication,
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
    cache_read_tokens: Option<u64>,
    cache_write_tokens: Option<u64>,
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
    authentication: Option<Authentication>,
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
    base_url: String,
    authentication: Authentication,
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
impl Drop for RpcGuard {
    fn drop(&mut self) {
        self._task.abort();
    }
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
                authentication: Authentication::Bearer,
                base_url: "https://api.openai.com/v1/".to_string(),
                default_model: "gpt-4.1-mini".to_string(),
                organization: String::new(),
                project: String::new(),
            },
            network: NetworkSettings {
                authentication: Authentication::Bearer,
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

        let offers = conversation::start_bridge(context.clone());
        let public_dir = app_root().join("public");

        let app = Router::new()
            .route("/api/bootstrap", get(api_bootstrap))
            .route("/api/stats", get(api_stats))
            .route("/api/settings", post(api_settings))
            .route("/api/network/claim", post(api_network_claim))
            .route("/api/network/disconnect", post(api_network_disconnect))
            .route("/api/models", get(api_models))
            .route("/api/test-chat", post(api_test_chat))
            .route("/api/conversation/offer", post(api_conversation_offer))
            .layer(axum::Extension(offers))
            .fallback_service(ServeDir::new(public_dir).append_index_html_on_directories(true))
            .layer(middleware::from_fn(log_http_request))
            .with_state(context);

        let listener = TcpListener::bind(SocketAddr::from(([0, 0, 0, 0], PORT)))
            .await
            .map_err(|err| format!("failed to bind port {PORT}: {err}"))?;
        eprintln!("sandstorm-llm-gateway listening on {PORT}");
        axum::serve(listener, app)
            .await
            .map_err(|err| format!("server failed: {err}"))
    }))
}

fn app_root() -> PathBuf {
    std::env::var_os("LLM_GATEWAY_APP_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(DEFAULT_APP_ROOT))
}

async fn api_bootstrap(State(context): State<AppContext>) -> Result<Json<Value>, AppError> {
    let state = context.snapshot().await;
    Ok(Json(json!({
        "outboundSessionQuery": powerbox_query_for_outbound_session(&state.provider.base_url, state.provider.authentication)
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
    let authentication = payload.authentication;
    if normalize_base_url(&payload.base_url).ok().as_ref() != Some(&provider_base_url)
        || authentication != current.provider.authentication
    {
        return Err(AppError::new(
            StatusCode::CONFLICT,
            "Provider settings changed; connect again",
        ));
    }
    let request_token = payload.request_token;
    let save_label_for_claim = save_label.clone();

    let saved_token = run_bridge_task(move |bridge| async move {
        claim_and_save_capability(&bridge, &session_id, &request_token, &save_label_for_claim).await
    })
    .await
    .map_err(bad_gateway_error)?;

    let mut token_to_drop = None;
    let result = context
        .update_state(|next| {
            if normalize_base_url(&next.provider.base_url).ok().as_ref() != Some(&provider_base_url)
                || next.provider.authentication != authentication
            {
                return Err(AppError::new(
                    StatusCode::CONFLICT,
                    "Provider settings changed; connect again",
                ));
            }
            token_to_drop = clear_saved_network(&mut next.network);
            next.network.authentication = authentication;
            next.network.saved_token = saved_token.clone();
            next.network.connected_at = Utc::now().to_rfc3339();
            next.network.base_url = provider_base_url;
            next.network.save_label = save_label;
            Ok(())
        })
        .await;
    if let Err(error) = result {
        drop_saved_capability_best_effort(saved_token).await;
        return Err(error);
    }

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
            run_bridge_task(
                move |bridge| async move { drop_saved_capability(&bridge, &token).await },
            ),
        )
        .await;
        if !matches!(result, Ok(Ok(()))) {
            eprintln!("disconnected locally; saved capability cleanup failed");
            warning = Some("Disconnected locally. Sandstorm could not remove the saved token. Revoke the connection in its provider to invalidate provider access.");
        }
    }
    Ok(Json(json!({ "ok": true, "warning": warning })))
}

async fn api_models(State(context): State<AppContext>) -> Result<Json<Value>, AppError> {
    let state = context.snapshot().await;
    let models = run_local_task(move || conversation::list_models(state))
        .await
        .map_err(bad_gateway_error)?;
    Ok(Json(json!({ "models": models })))
}

async fn api_test_chat(
    State(context): State<AppContext>,
    Json(payload): Json<TestChatPayload>,
) -> Result<Json<Value>, AppError> {
    run_local_task(move || async move { conversation::test_chat(context, payload).await })
        .await
        .map(Json)
        .map_err(bad_gateway_error)
}

async fn api_conversation_offer(
    axum::Extension(sender): axum::Extension<conversation::OfferSender>,
    headers: HeaderMap,
) -> Result<Json<Value>, AppError> {
    conversation::offer(&sender, sandstorm_session_id(&headers)?)
        .await
        .map_err(bad_gateway_error)?;
    Ok(Json(json!({"ok": true})))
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
            "authentication": state.provider.authentication,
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
        if let Some(value) = provider.authentication {
            if value != state.provider.authentication {
                *token_to_drop = clear_saved_network(&mut state.network);
                state.provider.authentication = value;
            }
        }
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
    static LOG_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _guard = LOG_LOCK.lock().map_err(|_| "Request log lock poisoned")?;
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

fn powerbox_query_for_outbound_session(
    base_url: &str,
    authentication: Authentication,
) -> Result<String, String> {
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
        .set_kind(match authentication {
            Authentication::Bearer => outbound::powerbox_tag::authentication_method::Kind::Bearer,
            Authentication::None => outbound::powerbox_tag::authentication_method::Kind::None,
        });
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
    method: outbound::Method,
    provider_path: &str,
    body: Vec<u8>,
    provider_headers: Vec<(String, String)>,
) -> Result<OutgoingResponse, String> {
    let (head_tx, head_rx) = tokio::sync::oneshot::channel();
    let (body_tx, mut body_rx) = tokio::sync::mpsc::channel(1);
    let mut headers = Some(head_tx);
    let send = send_streaming_provider_request(
        session,
        method,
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
mod managed_api_tests {
    use super::*;

    #[test]
    fn powerbox_requests_bearer_outbound_session_at_the_normalized_base() {
        let query = powerbox_query_for_outbound_session(
            "https://api.openai.com/v1/",
            Authentication::Bearer,
        )
        .unwrap();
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
    fn unauthenticated_grant_and_authentication_changes() {
        let query = powerbox_query_for_outbound_session(
            "http://ollama.internal:11434/v1/",
            Authentication::None,
        )
        .unwrap();
        let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(query)
            .unwrap();
        let message =
            capnp::serialize_packed::read_message(&mut bytes.as_slice(), Default::default())
                .unwrap();
        let descriptor = message
            .get_root::<powerbox_capnp::powerbox_descriptor::Reader>()
            .unwrap();
        let hint = descriptor
            .get_tags()
            .unwrap()
            .get(0)
            .get_value()
            .get_as::<outbound::powerbox_tag::Reader>()
            .unwrap();
        assert_eq!(
            hint.get_base_url().unwrap(),
            "http://ollama.internal:11434/v1"
        );
        let methods = hint.get_authentication_methods().unwrap();
        assert_eq!(methods.len(), 1);
        assert_eq!(
            methods.get(0).get_kind().unwrap(),
            outbound::powerbox_tag::authentication_method::Kind::None
        );

        let mut state = PersistedState::default();
        state.network.saved_token = "old-bearer-grant".into();
        let payload =
            serde_json::from_value(json!({"provider":{"authentication":"none"}})).unwrap();
        let mut dropped = None;
        apply_settings_payload(&mut state, payload, &mut dropped).unwrap();
        assert_eq!(dropped.as_deref(), Some("old-bearer-grant"));
        assert!(state.network.saved_token.is_empty());
        assert_eq!(state.provider.authentication, Authentication::None);
        assert_eq!(sanitize_state(&state)["provider"]["authentication"], "none");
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
    fn legacy_secret_settings_are_rejected() {
        assert!(serde_json::from_value::<SettingsPayload>(json!({
            "provider": {"apiKey": "value"}
        }))
        .is_err());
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

type BodySender = tokio::sync::mpsc::Sender<Result<Vec<u8>, std::io::Error>>;
type HeaderSender = tokio::sync::oneshot::Sender<Result<OutgoingResponse, String>>;
type StreamCompletion = tokio::sync::oneshot::Sender<Result<(), String>>;

struct ProviderBodyStream {
    body: std::cell::RefCell<Option<BodySender>>,
    completed: std::cell::RefCell<Option<StreamCompletion>>,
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
        let sender = self
            .body
            .borrow()
            .as_ref()
            .cloned()
            .ok_or_else(|| capnp::Error::failed("Write after stream completion.".into()))?;
        sender
            .send(Ok(bytes))
            .await
            .map_err(|_| capnp::Error::disconnected("Response consumer disconnected.".into()))
    }
    async fn done(
        self: capnp::capability::Rc<Self>,
        _params: util_capnp::byte_stream::DoneParams,
        _results: util_capnp::byte_stream::DoneResults,
    ) -> capnp::Result<()> {
        self.body.borrow_mut().take();
        if let Some(completed) = self.completed.borrow_mut().take() {
            let _ = completed.send(Ok(()));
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
    method: outbound::Method,
    provider_path: &str,
    body: Vec<u8>,
    provider_headers: Vec<(String, String)>,
    headers: &mut Option<HeaderSender>,
    sender: BodySender,
) -> Result<StatusCode, String> {
    let (completed, completion) = tokio::sync::oneshot::channel();
    let sink: util_capnp::byte_stream::Client = capnp_rpc::new_client(ProviderBodyStream {
        body: std::cell::RefCell::new(Some(sender)),
        completed: std::cell::RefCell::new(Some(completed)),
    });
    let mut request = session.request_streaming_request();
    {
        let mut params = request.get();
        params.set_method(method);
        params.set_path(provider_path.trim_start_matches('/'));
        params.set_response_stream(sink);
        let mut fields = provider_headers;
        if method == outbound::Method::Get {
            fields.push(("accept".into(), "application/json".into()));
        } else {
            fields.push(("content-type".into(), "application/json".into()));
            fields.push((
                "accept".into(),
                "text/event-stream, application/json".into(),
            ));
        }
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
    // ByteStream.expectSize is an optional hint; its contract requires callers
    // to ignore exceptions, including implementations without this method.
    let _ = size.send().promise.await;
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
        result?;
        Ok::<_, String>(status)
    };
    let ((), result) = futures_util::try_join!(upload, receive)?;
    Ok(result)
}

#[cfg(test)]
mod streaming_tests {
    use super::*;
    use std::cell::{Cell, RefCell};
    use std::rc::Rc;

    #[tokio::test(flavor = "current_thread")]
    async fn done_closes_body_even_when_peer_retains_capability() {
        let (body, mut receiver) = tokio::sync::mpsc::channel(1);
        let (completed, completion) = tokio::sync::oneshot::channel();
        let sink: util_capnp::byte_stream::Client = capnp_rpc::new_client(ProviderBodyStream {
            body: RefCell::new(Some(body)),
            completed: RefCell::new(Some(completed)),
        });
        let mut write = sink.write_request();
        write.get().set_data(b"final chunk");
        write.send().promise.await.unwrap();
        sink.done_request().send().promise.await.unwrap();
        completion.await.unwrap().unwrap();
        assert_eq!(receiver.recv().await.unwrap().unwrap(), b"final chunk");
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(1), receiver.recv())
                .await
                .unwrap()
                .is_none()
        );
        assert!(sink.write_request().send().promise.await.is_err());
    }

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
            Err(capnp::Error::unimplemented("optional size hint".into()))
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
                    let response = send_provider_request(
                        session,
                        outbound::Method::Post,
                        "/responses",
                        b"{}".to_vec(),
                        Vec::new(),
                    )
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
                            outbound::Method::Post,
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
                        if mode == "success" || mode == "no-terminal" {
                            assert_eq!(result.unwrap(), StatusCode::OK);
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
}
