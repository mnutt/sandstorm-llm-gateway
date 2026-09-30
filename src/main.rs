use std::cell::RefCell;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;

use axum::body::Body;
use axum::extract::State;
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Response, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response as AxumResponse};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine as _;
use capnp::capability::Rc as CapRc;
use capnp::traits::HasTypeId;
use capnp_rpc::{new_client, rpc_twoparty_capnp, twoparty, RpcSystem};
use chrono::Utc;
use futures_util::io::AsyncReadExt as FuturesAsyncReadExt;
use sandstorm::grain_capnp;
use sandstorm::powerbox_capnp;
use sandstorm::sandstorm_http_bridge_capnp;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::net::{TcpListener, UnixStream};
use tokio::runtime::Builder;
use tokio::sync::{oneshot, Mutex};
use tokio::task::LocalSet;
use tokio_util::compat::TokioAsyncReadCompatExt;
use tower_http::services::ServeDir;
use url::Url;

mod util_capnp {
    pub use sandstorm::util_capnp::*;
}

mod outbound_http_session_capnp {
    #![allow(dead_code)]
    include!(concat!(env!("OUT_DIR"), "/outbound_http_session_capnp.rs"));
}

use outbound_http_session_capnp::outbound_http_session;

const PORT: u16 = 8000;
const DEFAULT_APP_ROOT: &str = "/opt/app";
const DATA_DIR: &str = "/var/llm-proxy";
const APP_STATE_PATH: &str = "/var/llm-proxy/app-state.json";
const REQUEST_LOG_PATH: &str = "/var/llm-proxy/request-log.json";
const DOWNSTREAM_CANONICAL_URL: &str = "https://sandstorm.io/llm-conversation-api/v1alpha1";
const OUTBOUND_HTTP_METHOD: outbound_http_session::Method = outbound_http_session::Method::Post;

type OutboundHttpSessionClient = outbound_http_session::Client;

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
    api_key: String,
    organization: String,
    project: String,
    default_model: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct NetworkSettings {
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
    cost: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct Usage {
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
    total_cost: f64,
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
struct ProviderSettingsPatch {
    base_url: Option<String>,
    api_key: Option<String>,
    organization: Option<String>,
    project: Option<String>,
    default_model: Option<String>,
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
    messages: Value,
}

#[derive(Clone)]
struct BridgeClient {
    bridge: sandstorm_http_bridge_capnp::sandstorm_http_bridge::Client,
    sandstorm_api: grain_capnp::sandstorm_api::Client<capnp::any_pointer::Owned>,
}

struct RpcGuard {
    _task: tokio::task::JoinHandle<()>,
}

struct CollectingByteStream {
    body: Rc<RefCell<Vec<u8>>>,
    done: Rc<RefCell<Option<oneshot::Sender<()>>>>,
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
                api_key: String::new(),
                organization: String::new(),
                project: String::new(),
                default_model: "gpt-4.1-mini".to_string(),
            },
            network: NetworkSettings {
                saved_token: String::new(),
                connected_at: String::new(),
                base_url: String::new(),
                save_label: "outbound HTTP access for llm provider".to_string(),
            },
            test_chat: TestChatSettings {
                system_prompt: "You are a concise assistant.".to_string(),
            },
            notes: Notes {
                network_capability_warning: "This grain uses a Sandstorm outbound HTTP capability scoped to the configured upstream provider base URL.".to_string(),
            },
        }
    }
}

impl util_capnp::byte_stream::Server for CollectingByteStream {
    async fn write(
        self: CapRc<Self>,
        params: util_capnp::byte_stream::WriteParams,
        _: util_capnp::byte_stream::WriteResults,
    ) -> Result<(), capnp::Error> {
        let data = params.get()?.get_data()?;
        self.body.borrow_mut().extend_from_slice(data);
        Ok(())
    }

    async fn done(
        self: CapRc<Self>,
        _: util_capnp::byte_stream::DoneParams,
        _: util_capnp::byte_stream::DoneResults,
    ) -> Result<(), capnp::Error> {
        if let Some(done) = self.done.borrow_mut().take() {
            let _ = done.send(());
        }
        Ok(())
    }

    async fn expect_size(
        self: CapRc<Self>,
        _: util_capnp::byte_stream::ExpectSizeParams,
        _: util_capnp::byte_stream::ExpectSizeResults,
    ) -> Result<(), capnp::Error> {
        Ok(())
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
        let context = AppContext {
            state: Arc::new(Mutex::new(load_state()?)),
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
            .route(
                "/conversation/v1/chat/completions",
                post(api_chat_completions),
            )
            .route(
                "/conversation//v1/chat/completions",
                post(api_chat_completions),
            )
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
        "outboundHttpQuery": powerbox_query_for_outbound_http(&state.provider.base_url)
            .map_err(internal_error)?,
        "state": sanitize_state(&state),
    })))
}

async fn api_stats() -> Result<Json<Value>, AppError> {
    let logs = load_request_log().map_err(internal_error)?;
    let mut totals = RequestTotals::default();
    for entry in &logs {
        totals.requests += 1;
        if entry.status == "success" {
            totals.successes += 1;
        } else {
            totals.errors += 1;
        }
        totals.prompt_tokens += entry.usage.prompt_tokens;
        totals.completion_tokens += entry.usage.completion_tokens;
        totals.total_tokens += entry.usage.total_tokens;
        totals.total_cost += entry.cost;
    }

    Ok(Json(json!({
        "totals": totals,
        "recent": logs.into_iter().take(10).collect::<Vec<_>>(),
    })))
}

async fn api_settings(
    State(context): State<AppContext>,
    Json(payload): Json<SettingsPayload>,
) -> Result<Json<Value>, AppError> {
    eprintln!(
        "settings update: provider.base_url={:?} provider.organization={:?} provider.project={:?} provider.default_model={:?} gateway.model_allowlist={:?} network.save_label={:?} test_chat.system_prompt_present={}",
        payload.provider.as_ref().and_then(|value| value.base_url.as_ref()),
        payload.provider.as_ref().and_then(|value| value.organization.as_ref()),
        payload.provider.as_ref().and_then(|value| value.project.as_ref()),
        payload.provider.as_ref().and_then(|value| value.default_model.as_ref()),
        payload.gateway.as_ref().and_then(|value| value.model_allowlist.as_ref()),
        payload.network.as_ref().and_then(|value| value.save_label.as_ref()),
        payload
            .test_chat
            .as_ref()
            .and_then(|value| value.system_prompt.as_ref())
            .is_some()
    );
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
            format!("Configure a valid provider base URL before requesting outbound HTTP access: {message}"),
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
    let token = context.snapshot().await.network.saved_token;
    if !token.is_empty() {
        let token_to_drop = token.clone();
        run_bridge_task(move |bridge| async move {
            drop_saved_capability(&bridge, &token_to_drop).await
        })
        .await
        .map_err(bad_gateway_error)?;
    }

    context
        .update_state(|next| {
            if next.network.saved_token == token {
                clear_saved_network(&mut next.network);
            }
            Ok(())
        })
        .await?;

    Ok(Json(json!({ "ok": true })))
}

async fn api_test_chat(
    State(context): State<AppContext>,
    Json(payload): Json<TestChatPayload>,
) -> Result<Response<Body>, AppError> {
    let state = context.snapshot().await;
    let model = payload
        .model
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| state.provider.default_model.clone());
    let body = json!({
        "model": model,
        "messages": payload.messages,
    });
    proxy_provider_request(&state, "/chat/completions", body).await
}

async fn api_conversation_descriptor() -> Result<Json<Value>, AppError> {
    Ok(Json(json!({
        "canonical_url": DOWNSTREAM_CANONICAL_URL,
        "api_style": "openai-compatible",
        "endpoints": {
            "models": "/conversation/v1/models",
            "chat_completions": "/conversation/v1/chat/completions",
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

async fn api_chat_completions(
    State(context): State<AppContext>,
    Json(payload): Json<Value>,
) -> Result<Response<Body>, AppError> {
    let state = context.snapshot().await;
    proxy_provider_request(&state, "/chat/completions", payload).await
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
            "Request internet access through Powerbox before invoking the gateway.",
        ));
    }
    if state.provider.api_key.trim().is_empty() {
        return Err(AppError::new(
            StatusCode::PRECONDITION_FAILED,
            "Configure an API key before invoking the gateway.",
        ));
    }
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
            "Reconnect outbound HTTP access after changing the provider base URL.",
        ));
    }
    // Apply the fallback to the forwarded body, not just the request log.
    let requested_model = apply_default_model(&mut payload, &state.provider.default_model)?;
    let started = std::time::Instant::now();
    let provider_name = provider_label(&state.provider.base_url);

    let network_token = state.network.saved_token.clone();
    let provider_settings = state.provider.clone();
    let response = run_bridge_task(move |bridge| async move {
        let outbound_http = restore_saved_outbound_http_session(&bridge, &network_token).await?;
        let request_body = serde_json::to_vec(&payload)
            .map_err(|err| format!("failed to encode request body: {err}"))?;
        send_provider_request(
            outbound_http,
            &provider_settings,
            provider_path,
            request_body,
        )
        .await
    })
    .await
    .map_err(bad_gateway_error)?;

    let latency = started.elapsed().as_millis() as u64;
    let content_type = response
        .headers
        .get(CONTENT_TYPE)
        .cloned()
        .unwrap_or_else(|| HeaderValue::from_static("application/json"));
    let parsed = serde_json::from_slice::<Value>(&response.body).ok();
    let usage = parsed.as_ref().map(normalize_usage).unwrap_or_default();
    let cost = parsed
        .as_ref()
        .and_then(|value| value.get("usage"))
        .and_then(|value| value.get("cost"))
        .and_then(|value| value.get("total_cost"))
        .and_then(Value::as_f64)
        .unwrap_or(0.0);

    let entry = RequestLogEntry {
        id: format!(
            "log-{}",
            Utc::now().timestamp_nanos_opt().unwrap_or_default()
        ),
        timestamp: Utc::now().to_rfc3339(),
        provider: provider_name,
        model: parsed
            .as_ref()
            .and_then(|value| value.get("model"))
            .and_then(Value::as_str)
            .unwrap_or(&requested_model)
            .to_string(),
        status: if response.status.is_success() {
            "success".to_string()
        } else {
            "error".to_string()
        },
        path: provider_path.to_string(),
        latency,
        usage,
        cost,
    };
    append_request_log(entry).map_err(internal_error)?;

    let mut outgoing = Response::builder().status(response.status);
    outgoing = outgoing.header(CONTENT_TYPE, content_type);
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
            "apiKey": if state.provider.api_key.is_empty() { "" } else { "configured" },
            "apiKeyConfigured": !state.provider.api_key.is_empty(),
            "organization": state.provider.organization,
            "project": state.provider.project,
            "defaultModel": state.provider.default_model,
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
        if let Some(value) = provider.api_key {
            if !value.trim().is_empty() {
                state.provider.api_key = value;
            }
        }
        if let Some(value) = provider.organization {
            state.provider.organization = value;
        }
        if let Some(value) = provider.project {
            state.provider.project = value;
        }
        if let Some(value) = provider.default_model {
            state.provider.default_model = value;
        }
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

fn normalize_usage(payload: &Value) -> Usage {
    let Some(usage) = payload.get("usage") else {
        return Usage::default();
    };
    let prompt_tokens = usage
        .get("prompt_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let completion_tokens = usage
        .get("completion_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let total_tokens = usage
        .get("total_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(prompt_tokens + completion_tokens);
    Usage {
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

fn powerbox_query_for_outbound_http(base_url: &str) -> Result<String, String> {
    let mut message = capnp::message::Builder::new_default();
    let mut descriptor = message.init_root::<powerbox_capnp::powerbox_descriptor::Builder<'_>>();
    let mut tags = descriptor.reborrow().init_tags(1);
    let mut tag = tags.reborrow().get(0);
    tag.set_id(OutboundHttpSessionClient::TYPE_ID);
    let value = tag.init_value();
    let mut powerbox_tag = value.init_as::<outbound_http_session::powerbox_tag::Builder<'_>>();
    powerbox_tag.set_base_url(&normalize_base_url(base_url)?);
    let mut methods = powerbox_tag.reborrow().init_methods(1);
    methods.set(0, OUTBOUND_HTTP_METHOD);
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

async fn restore_saved_outbound_http_session(
    bridge: &BridgeClient,
    token_hex: &str,
) -> Result<OutboundHttpSessionClient, String> {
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
        .get_as_capability::<OutboundHttpSessionClient>()
        .map_err(|err| format!("saved capability is not a usable OutboundHttpSession: {err}"))
}

async fn send_provider_request(
    outbound_http: OutboundHttpSessionClient,
    provider: &ProviderSettings,
    provider_path: &str,
    body: Vec<u8>,
) -> Result<OutgoingResponse, String> {
    let response_body = Rc::new(RefCell::new(Vec::new()));
    let (done_tx, done_rx) = oneshot::channel();
    let response_stream: util_capnp::byte_stream::Client = new_client(CollectingByteStream {
        body: response_body.clone(),
        done: Rc::new(RefCell::new(Some(done_tx))),
    });

    let mut request = outbound_http.request_request();
    request.get().set_method(OUTBOUND_HTTP_METHOD);
    request
        .get()
        .set_path(provider_path.trim_start_matches('/'));
    request.get().set_body(&body);
    request.get().set_response_stream(response_stream);

    let header_count = 2
        + usize::from(!provider.organization.trim().is_empty())
        + usize::from(!provider.project.trim().is_empty());
    let mut headers = request.get().init_headers(header_count as u32);
    headers.reborrow().get(0).set_name(CONTENT_TYPE.as_str());
    headers.reborrow().get(0).set_value("application/json");
    headers.reborrow().get(1).set_name(AUTHORIZATION.as_str());
    headers
        .reborrow()
        .get(1)
        .set_value(format!("Bearer {}", provider.api_key));

    let mut next_header = 2;

    if !provider.organization.trim().is_empty() {
        headers
            .reborrow()
            .get(next_header)
            .set_name("OpenAI-Organization");
        headers
            .reborrow()
            .get(next_header)
            .set_value(provider.organization.as_str());
        next_header += 1;
    }
    if !provider.project.trim().is_empty() {
        headers
            .reborrow()
            .get(next_header)
            .set_name("OpenAI-Project");
        headers
            .reborrow()
            .get(next_header)
            .set_value(provider.project.as_str());
    }

    let response = request
        .send()
        .promise
        .await
        .map_err(|err| format!("OutboundHttpSession.request() failed: {err}"))?;
    let response_reader = response
        .get()
        .map_err(|err| format!("failed to decode outbound HTTP response: {err}"))?;
    done_rx
        .await
        .map_err(|err| format!("outbound HTTP response stream ended unexpectedly: {err}"))?;

    let status = StatusCode::from_u16(response_reader.get_status_code())
        .map_err(|err| format!("provider returned invalid HTTP status: {err}"))?;
    let mut response_headers = HeaderMap::new();
    for header in response_reader
        .get_headers()
        .map_err(|err| format!("failed to read outbound HTTP response headers: {err}"))?
        .iter()
    {
        let name = header
            .get_name()
            .map_err(|err| format!("failed to read response header name: {err}"))?;
        let value = header
            .get_value()
            .map_err(|err| format!("failed to read response header value: {err}"))?
            .to_str()
            .map_err(|err| format!("response header value is not utf-8: {err}"))?;
        if let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(value),
        ) {
            response_headers.append(name, value);
        }
    }
    let body = std::mem::take(&mut *response_body.borrow_mut());

    Ok(OutgoingResponse {
        status,
        headers: response_headers,
        body,
    })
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
            "Saved outbound HTTP capability is no longer valid. Reconnect the upstream provider capability.",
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
    fn missing_null_and_blank_models_use_the_default_in_the_forwarded_body() {
        for mut payload in [
            json!({"messages": [], "stream": true}),
            json!({"model": null, "messages": [], "stream": true}),
            json!({"model": "  ", "messages": [], "stream": true}),
        ] {
            let model = apply_default_model(&mut payload, "gpt-6-luna").unwrap();
            assert_eq!(model, "gpt-6-luna");
            let forwarded: Value =
                serde_json::from_slice(&serde_json::to_vec(&payload).unwrap()).unwrap();
            assert_eq!(forwarded["model"], "gpt-6-luna");
            assert_eq!(forwarded["messages"], json!([]));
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
