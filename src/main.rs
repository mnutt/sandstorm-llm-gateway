use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use axum::body::Body;
use axum::extract::State;
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE, HOST};
use axum::http::{HeaderMap, HeaderValue, Method, Response, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response as AxumResponse};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine as _;
use bytes::Bytes;
use capnp::capability::Rc as CapRc;
use capnp::traits::HasTypeId;
use capnp_rpc::{RpcSystem, new_client, rpc_twoparty_capnp, twoparty};
use chrono::Utc;
use futures_util::io::AsyncReadExt as FuturesAsyncReadExt;
use http_body_util::{BodyExt, Full};
use hyper::Request as HyperRequest;
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use sandstorm::grain_capnp;
use sandstorm::ip_capnp;
use sandstorm::powerbox_capnp;
use sandstorm::sandstorm_http_bridge_capnp;
use sandstorm::util_capnp;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::net::{TcpListener, UnixStream};
use tokio::runtime::Builder;
use tokio::sync::Mutex;
use tokio::task::LocalSet;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls;
use tokio_util::compat::TokioAsyncReadCompatExt;
use tower_http::services::ServeDir;
use url::Url;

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

struct SandstormStream {
    io: DuplexStream,
    _downstream: util_capnp::byte_stream::Client,
    _pump: tokio::task::JoinHandle<()>,
}

struct ForwardingByteStream {
    writer: Arc<Mutex<tokio::io::WriteHalf<DuplexStream>>>,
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
                save_label: "outbound network access for llm provider".to_string(),
            },
            test_chat: TestChatSettings {
                system_prompt: "You are a concise assistant.".to_string(),
            },
            notes: Notes {
                network_capability_warning: "This grain uses a raw IpNetwork capability because direct OpenAI-style bearer authentication conflicts with Sandstorm's HTTP ApiSession authorization routing.".to_string(),
            },
        }
    }
}

impl util_capnp::byte_stream::Server for ForwardingByteStream {
    async fn write(
        self: CapRc<Self>,
        params: util_capnp::byte_stream::WriteParams,
        _: util_capnp::byte_stream::WriteResults,
    ) -> Result<(), capnp::Error> {
        let writer = self.writer.clone();
        let data = params.get()?.get_data()?.to_vec();
        let mut guard = writer.lock().await;
        guard
            .write_all(&data)
            .await
            .map_err(|err| capnp::Error::failed(format!("byte stream write failed: {err}")))?;
        Ok(())
    }

    async fn done(
        self: CapRc<Self>,
        _: util_capnp::byte_stream::DoneParams,
        _: util_capnp::byte_stream::DoneResults,
    ) -> Result<(), capnp::Error> {
        let writer = self.writer.clone();
        let mut guard = writer.lock().await;
        guard
            .shutdown()
            .await
            .map_err(|err| capnp::Error::failed(format!("byte stream shutdown failed: {err}")))?;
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
            .route("/conversation/.well-known/llm-conversation-api", get(api_conversation_descriptor))
            .route("/conversation//.well-known/llm-conversation-api", get(api_conversation_descriptor))
            .route("/conversation/v1/models", get(api_models))
            .route("/conversation//v1/models", get(api_models))
            .route("/conversation/v1/chat/completions", post(api_chat_completions))
            .route("/conversation//v1/chat/completions", post(api_chat_completions))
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
    let state = context.state.lock().await.clone();
    Ok(Json(json!({
        "downstreamCanonicalUrl": DOWNSTREAM_CANONICAL_URL,
        "ipNetworkQuery": powerbox_query_for_interface(ip_capnp::ip_network::Client::TYPE_ID)
            .map_err(internal_error)?,
        "state": sanitize_state(&state),
    })))
}

async fn api_stats() -> Result<Json<Value>, AppError> {
    let logs = load_request_log().map_err(internal_error)?;
    let totals = logs.iter().fold(
        json!({
            "requests": 0_u64,
            "successes": 0_u64,
            "errors": 0_u64,
            "promptTokens": 0_u64,
            "completionTokens": 0_u64,
            "totalTokens": 0_u64,
            "totalCost": 0.0_f64,
        }),
        |mut acc, entry| {
            acc["requests"] = json!(acc["requests"].as_u64().unwrap_or(0) + 1);
            if entry.status == "success" {
                acc["successes"] = json!(acc["successes"].as_u64().unwrap_or(0) + 1);
            } else {
                acc["errors"] = json!(acc["errors"].as_u64().unwrap_or(0) + 1);
            }
            acc["promptTokens"] = json!(acc["promptTokens"].as_u64().unwrap_or(0) + entry.usage.prompt_tokens);
            acc["completionTokens"] = json!(acc["completionTokens"].as_u64().unwrap_or(0) + entry.usage.completion_tokens);
            acc["totalTokens"] = json!(acc["totalTokens"].as_u64().unwrap_or(0) + entry.usage.total_tokens);
            acc["totalCost"] = json!(acc["totalCost"].as_f64().unwrap_or(0.0) + entry.cost);
            acc
        },
    );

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
    let mut guard = context.state.lock().await;
    let mut next = guard.clone();

    if let Some(gateway) = payload.gateway {
        if let Some(value) = gateway.model_allowlist {
            next.gateway.model_allowlist = value;
        }
    }

    if let Some(provider) = payload.provider {
        if let Some(value) = provider.base_url {
            next.provider.base_url = value;
        }
        if let Some(value) = provider.api_key {
            if !value.trim().is_empty() {
                next.provider.api_key = value;
            }
        }
        if let Some(value) = provider.organization {
            next.provider.organization = value;
        }
        if let Some(value) = provider.project {
            next.provider.project = value;
        }
        if let Some(value) = provider.default_model {
            next.provider.default_model = value;
        }
    }

    if let Some(network) = payload.network {
        if let Some(value) = network.save_label {
            next.network.save_label = value;
        }
    }

    if let Some(test_chat) = payload.test_chat {
        if let Some(value) = test_chat.system_prompt {
            next.test_chat.system_prompt = value;
        }
    }

    save_state(&next).map_err(internal_error)?;
    *guard = next;
    eprintln!(
        "settings saved: provider.base_url={} provider.organization={} provider.project={} provider.default_model={} gateway.model_allowlist={} network.save_label={}",
        guard.provider.base_url,
        guard.provider.organization,
        guard.provider.project,
        guard.provider.default_model,
        guard.gateway.model_allowlist,
        guard.network.save_label
    );

    Ok(Json(json!({ "ok": true })))
}

async fn api_network_claim(
    State(context): State<AppContext>,
    headers: HeaderMap,
    Json(payload): Json<ClaimPayload>,
) -> Result<Json<Value>, AppError> {
    let session_id = sandstorm_session_id(&headers)?;
    let current = context.state.lock().await.clone();
    let save_label = if payload.save_label.trim().is_empty() {
        current.network.save_label
    } else {
        payload.save_label
    };
    let request_token = payload.request_token.clone();
    let save_label_for_claim = save_label.clone();
    let session_id_for_claim = session_id.clone();

    let saved_token = run_local_task(move || async move {
        with_bridge_client(|bridge| async move {
            claim_and_save_ip_network(
                &bridge,
                &session_id_for_claim,
                &request_token,
                &save_label_for_claim,
            )
            .await
        })
        .await
    })
    .await
    .map_err(bad_gateway_error)?;

    let mut guard = context.state.lock().await;
    let mut next = guard.clone();
    next.network.saved_token = saved_token;
    next.network.connected_at = Utc::now().to_rfc3339();
    next.network.save_label = save_label;
    save_state(&next).map_err(internal_error)?;
    *guard = next;

    Ok(Json(json!({ "ok": true })))
}

async fn api_network_disconnect(State(context): State<AppContext>) -> Result<Json<Value>, AppError> {
    let mut guard = context.state.lock().await;
    if !guard.network.saved_token.is_empty() {
        let token = guard.network.saved_token.clone();
        run_local_task(move || async move {
            with_bridge_client(|bridge| async move { drop_saved_capability(&bridge, &token).await })
                .await
        })
            .await
            .map_err(bad_gateway_error)?;
    }
    let mut next = guard.clone();
    next.network.saved_token.clear();
    next.network.connected_at.clear();
    save_state(&next).map_err(internal_error)?;
    *guard = next;
    Ok(Json(json!({ "ok": true })))
}

async fn api_test_chat(
    State(context): State<AppContext>,
    Json(payload): Json<TestChatPayload>,
) -> Result<Response<Body>, AppError> {
    let state = context.state.lock().await.clone();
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
    let state = context.state.lock().await.clone();
    let mut ids = allowed_models(&state);
    if ids.is_empty() {
        ids.push(state.provider.default_model.clone());
    }

    let data = ids
        .into_iter()
        .map(|id| {
            json!({
                "id": id,
                "object": "model",
                "created": 0,
                "owned_by": provider_label(&state.provider.base_url),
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
    let state = context.state.lock().await.clone();
    proxy_provider_request(&state, "/chat/completions", payload).await
}

async fn api_responses(
    State(context): State<AppContext>,
    Json(payload): Json<Value>,
) -> Result<Response<Body>, AppError> {
    let state = context.state.lock().await.clone();
    proxy_provider_request(&state, "/responses", payload).await
}

async fn proxy_provider_request(
    state: &PersistedState,
    provider_path: &str,
    payload: Value,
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
    let requested_model = payload
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or(&state.provider.default_model)
        .to_string();
    let started = std::time::Instant::now();
    let provider_name = provider_label(&state.provider.base_url);

    let network_token = state.network.saved_token.clone();
    let provider_settings = state.provider.clone();
    let provider_path_owned = provider_path.to_string();
    let response = run_local_task(move || async move {
        with_bridge_client(|bridge| async move {
            let ip_network = restore_saved_ip_network(&bridge, &network_token).await?;
            let request_body = serde_json::to_vec(&payload)
                .map_err(|err| format!("failed to encode request body: {err}"))?;
            send_provider_request(ip_network, &provider_settings, &provider_path_owned, request_body).await
        })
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
    let text = String::from_utf8_lossy(&response.body).to_string();
    let parsed = serde_json::from_slice::<Value>(&response.body).ok();
    let usage = parsed
        .as_ref()
        .map(normalize_usage)
        .unwrap_or_default();
    let cost = parsed
        .as_ref()
        .and_then(|value| value.get("usage"))
        .and_then(|value| value.get("cost"))
        .and_then(|value| value.get("total_cost"))
        .and_then(Value::as_f64)
        .unwrap_or(0.0);

    let entry = RequestLogEntry {
        id: format!("log-{}", Utc::now().timestamp_nanos_opt().unwrap_or_default()),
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
        .body(Body::from(text))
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
            "saveLabel": state.network.save_label,
        },
        "testChat": {
            "systemPrompt": state.test_chat.system_prompt,
        },
    })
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
        Err(err) => Err(format!("failed to read request log {REQUEST_LOG_PATH}: {err}")),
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
    let usage = payload.get("usage").cloned().unwrap_or(Value::Null);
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
        && !models.iter().any(|value| value == &state.provider.default_model)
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
        .ok_or_else(|| AppError::new(StatusCode::BAD_REQUEST, "Missing X-Sandstorm-Session-Id header."))
}

fn powerbox_query_for_interface(type_id: u64) -> Result<String, String> {
    let mut message = capnp::message::Builder::new_default();
    let mut descriptor = message.init_root::<powerbox_capnp::powerbox_descriptor::Builder<'_>>();
    let mut tags = descriptor.reborrow().init_tags(1);
    tags.reborrow().get(0).set_id(type_id);
    let mut bytes = Vec::new();
    capnp::serialize_packed::write_message(&mut bytes, &message)
        .map_err(|err| format!("failed to encode powerbox query: {err}"))?;
    Ok(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes))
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

async fn claim_and_save_ip_network(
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

async fn restore_saved_ip_network(
    bridge: &BridgeClient,
    token_hex: &str,
) -> Result<ip_capnp::ip_network::Client, String> {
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
        .get_as_capability::<ip_capnp::ip_network::Client>()
        .map_err(|err| format!("saved capability is not a usable IpNetwork: {err}"))
}

async fn send_provider_request(
    ip_network: ip_capnp::ip_network::Client,
    provider: &ProviderSettings,
    provider_path: &str,
    body: Vec<u8>,
) -> Result<OutgoingResponse, String> {
    let base_url = Url::parse(&provider.base_url)
        .map_err(|err| format!("invalid provider base URL {}: {err}", provider.base_url))?;
    let target_url = base_url
        .join(provider_path.trim_start_matches('/'))
        .map_err(|err| format!("failed to resolve provider path {provider_path}: {err}"))?;
    let host = target_url
        .host_str()
        .ok_or_else(|| format!("provider URL has no host: {target_url}"))?
        .to_string();
    let port = target_url
        .port_or_known_default()
        .ok_or_else(|| format!("provider URL has no usable port: {target_url}"))?;
    let request_uri = match target_url.query() {
        Some(query) => format!("{}?{query}", target_url.path()),
        None => target_url.path().to_string(),
    };
    let host_header = if target_url.port().is_some() {
        format!("{host}:{port}")
    } else {
        host.clone()
    };
    let stream = open_ip_network_stream(ip_network, &host, port).await?;

    if target_url.scheme() == "https" {
        let mut root_store = rustls::RootCertStore::empty();
        root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        let config = rustls::ClientConfig::builder()
            .with_root_certificates(root_store)
            .with_no_client_auth();
        let server_name = rustls::pki_types::ServerName::try_from(host.clone())
            .map_err(|err| format!("invalid tls server name {host}: {err}"))?;
        let tls = TlsConnector::from(Arc::new(config))
            .connect(server_name, stream.io)
            .await
            .map_err(|err| format!("tls connection failed: {err}"))?;
        send_http_request_over_io(
            TokioIo::new(tls),
            provider,
            &host_header,
            &request_uri,
            body,
        )
        .await
    } else {
        send_http_request_over_io(
            TokioIo::new(stream.io),
            provider,
            &host_header,
            &request_uri,
            body,
        )
        .await
    }
}

async fn send_http_request_over_io<T>(
    io: TokioIo<T>,
    provider: &ProviderSettings,
    host_header: &str,
    request_uri: &str,
    body: Vec<u8>,
) -> Result<OutgoingResponse, String>
where
    T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + 'static,
{
    let (mut sender, connection) = http1::handshake(io)
        .await
        .map_err(|err| format!("http handshake failed: {err}"))?;
    tokio::task::spawn_local(async move {
        let _ = connection.await;
    });

    let mut request = HyperRequest::builder()
        .method(Method::POST)
        .uri(request_uri)
        .header(HOST, host_header)
        .header(CONTENT_TYPE, "application/json")
        .header(AUTHORIZATION, format!("Bearer {}", provider.api_key));

    if !provider.organization.trim().is_empty() {
        request = request.header("OpenAI-Organization", provider.organization.as_str());
    }
    if !provider.project.trim().is_empty() {
        request = request.header("OpenAI-Project", provider.project.as_str());
    }

    let request = request
        .body(Full::new(Bytes::from(body)))
        .map_err(|err| format!("failed to build provider request: {err}"))?;
    let response = sender
        .send_request(request)
        .await
        .map_err(|err| format!("provider request failed: {err}"))?;
    let status = response.status();
    let headers = response.headers().clone();
    let body = response
        .into_body()
        .collect()
        .await
        .map_err(|err| format!("failed to read provider response body: {err}"))?
        .to_bytes()
        .to_vec();

    Ok(OutgoingResponse { status, headers, body })
}

async fn open_ip_network_stream(
    ip_network: ip_capnp::ip_network::Client,
    host: &str,
    port: u16,
) -> Result<SandstormStream, String> {
    let mut host_request = ip_network.get_remote_host_by_name_request();
    host_request.get().set_address(host);
    let host_response = host_request
        .send()
        .promise
        .await
        .map_err(|err| format!("IpNetwork.getRemoteHostByName() failed: {err}"))?;
    let remote_host = host_response
        .get()
        .map_err(|err| format!("failed to decode getRemoteHostByName() response: {err}"))?
        .get_host()
        .map_err(|err| format!("getRemoteHostByName() returned no host: {err}"))?;

    let mut port_request = remote_host.get_tcp_port_request();
    port_request.get().set_port_num(port);
    let port_response = port_request
        .send()
        .promise
        .await
        .map_err(|err| format!("IpRemoteHost.getTcpPort() failed: {err}"))?;
    let tcp_port = port_response
        .get()
        .map_err(|err| format!("failed to decode getTcpPort() response: {err}"))?
        .get_port()
        .map_err(|err| format!("getTcpPort() returned no port: {err}"))?;

    let (app_io, bridge_io) = tokio::io::duplex(64 * 1024);
    let (bridge_reader, bridge_writer) = tokio::io::split(bridge_io);
    let downstream_writer = Arc::new(Mutex::new(bridge_writer));
    let downstream: util_capnp::byte_stream::Client = new_client(ForwardingByteStream {
        writer: downstream_writer.clone(),
    });

    let mut connect_request = tcp_port.connect_request();
    connect_request.get().set_downstream(downstream.clone());
    let connect_response = connect_request
        .send()
        .promise
        .await
        .map_err(|err| format!("TcpPort.connect() failed: {err}"))?;
    let upstream = connect_response
        .get()
        .map_err(|err| format!("failed to decode connect() response: {err}"))?
        .get_upstream()
        .map_err(|err| format!("connect() returned no upstream stream: {err}"))?;

    let pump = tokio::task::spawn_local(async move {
        let mut reader = bridge_reader;
        let mut buffer = vec![0_u8; 16 * 1024];
        loop {
            let count = match reader.read(&mut buffer).await {
                Ok(count) => count,
                Err(err) => {
                    eprintln!("sandstorm stream pump read failed: {err}");
                    break;
                }
            };
            if count == 0 {
                let done_request = upstream.done_request();
                if let Err(err) = done_request.send().promise.await {
                    eprintln!("sandstorm stream pump done failed: {err}");
                }
                break;
            }

            let mut write_request = upstream.write_request();
            write_request.get().set_data(&buffer[..count]);
            if let Err(err) = write_request.send().promise.await {
                eprintln!("sandstorm stream pump write failed: {err}");
                break;
            }
        }
    });

    Ok(SandstormStream {
        io: app_io,
        _downstream: downstream,
        _pump: pump,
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
    if value.len() % 2 != 0 {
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
            "Saved network capability is no longer valid. Reconnect the upstream provider/network capability.",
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
