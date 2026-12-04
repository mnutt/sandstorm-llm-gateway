//! Native conversation capability, with provider-specific translation at the edge.
mod bridge;
mod codec;
mod model;
mod stream;
#[cfg(test)]
mod tests;
use crate::conversation_capnp as wire;
use crate::AppContext;
pub use bridge::{offer, start_bridge, OfferSender};
use capnp::capability::FromClientHook;
use model::*;
use sandstorm::grain_capnp::app_persistent;
use std::{cell::RefCell, rc::Rc};
use tokio::sync::{oneshot, watch};

const OBJECT_ID: &str = "conversation-provider-v1";
struct Provider {
    context: AppContext,
}
fn provider(context: AppContext) -> wire::conversation_provider::Client {
    let client: crate::gateway_capnp::persistent_provider::Client =
        capnp_rpc::new_client(Provider { context });
    client.cast_to()
}
impl crate::gateway_capnp::persistent_provider::Server for Provider {}
impl app_persistent::Server<capnp::text::Owned> for Provider {
    async fn save(
        self: Rc<Self>,
        _: app_persistent::SaveParams<capnp::text::Owned>,
        mut results: app_persistent::SaveResults<capnp::text::Owned>,
    ) -> capnp::Result<()> {
        results.get().set_object_id(OBJECT_ID)?;
        results
            .get()
            .init_label()
            .set_default_text("Conversation provider");
        Ok(())
    }
}
impl wire::conversation_provider::Server for Provider {
    async fn describe(
        self: Rc<Self>,
        _: wire::conversation_provider::DescribeParams,
        mut results: wire::conversation_provider::DescribeResults,
    ) -> capnp::Result<()> {
        let state = self.context.snapshot().await;
        let mut info = results.get().init_info();
        info.set_default_model(&state.provider.default_model);
        codec::profile(info.reborrow().init_features());
        let models = crate::allowed_models(&state);
        let mut target = info.init_models(models.len() as u32);
        for (i, m) in models.iter().enumerate() {
            target.set(i as u32, m);
        }
        Ok(())
    }
    async fn generate(
        self: Rc<Self>,
        params: wire::conversation_provider::GenerateParams,
        mut results: wire::conversation_provider::GenerateResults,
    ) -> capnp::Result<()> {
        let state = self.context.snapshot().await;
        let params = params.get()?;
        let request = codec::read_request(params.get_request()?, &state.provider.default_model)?;
        check_connection(&state, &request).map_err(capnp::Error::failed)?;
        let events = if params.has_events() {
            Some(params.get_events()?)
        } else {
            None
        };
        let generation = start_generation(execute(state, request, events.clone()), events);
        results.get().set_generation(generation);
        Ok(())
    }
}
fn start_generation(
    work: impl std::future::Future<Output = ResultData> + 'static,
    events: Option<wire::generation_events::Client>,
) -> wire::generation::Client {
    let (cancel_tx, cancel_rx) = oneshot::channel();
    let (result_tx, result_rx) = watch::channel(None);
    let task = tokio::task::spawn_local(async move {
        let work = async {
            let result = work.await;
            if let Some(events) = events {
                let mut call = events.emit_request();
                codec::result(call.get().init_event().init_complete(), &result);
                if let Err(error) = call.send().promise.await {
                    return ResultData::failed(format!("Event consumer disconnected: {error}"));
                }
            }
            result
        };
        let result = tokio::select! {
            result=work=>result,
            _=cancel_rx=>{let mut r=ResultData::failed("");r.reason=wire::generation_result::FinishReason::Cancelled;r},
        };
        result_tx.send_replace(Some(result));
    });
    capnp_rpc::new_client(Generation {
        cancel: RefCell::new(Some(cancel_tx)),
        result: result_rx,
        task,
    })
}

struct Generation {
    cancel: RefCell<Option<oneshot::Sender<()>>>,
    result: watch::Receiver<Option<ResultData>>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Generation {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl wire::generation::Server for Generation {
    async fn cancel(
        self: Rc<Self>,
        _: wire::generation::CancelParams,
        _: wire::generation::CancelResults,
    ) -> capnp::Result<()> {
        if let Some(cancel) = self.cancel.borrow_mut().take() {
            let _ = cancel.send(());
        }
        Ok(())
    }
    async fn finish(
        self: Rc<Self>,
        _: wire::generation::FinishParams,
        mut results: wire::generation::FinishResults,
    ) -> capnp::Result<()> {
        let mut rx = self.result.clone();
        loop {
            if let Some(result) = rx.borrow().as_ref() {
                codec::result(results.get().init_result(), result);
                return Ok(());
            }
            rx.changed()
                .await
                .map_err(|_| capnp::Error::failed("Generation task stopped".into()))?;
        }
    }
}
fn check_saved_connection(state: &crate::PersistedState) -> Result<(), String> {
    if state.network.saved_token.is_empty() {
        return Err("Connect a provider through Powerbox first".into());
    }
    if crate::normalize_base_url(&state.provider.base_url)?
        != crate::normalize_base_url(&state.network.base_url)?
        || state.provider.authentication != state.network.authentication
    {
        return Err("Reconnect after changing the provider URL or authentication".into());
    }
    Ok(())
}

fn check_connection(state: &crate::PersistedState, request: &Request) -> Result<(), String> {
    check_saved_connection(state)?;
    let url = crate::normalize_base_url(&state.provider.base_url)?;
    for block in request.messages.iter().flat_map(|m| &m.content) {
        if let Content::Continuation { provider, data, .. } = block {
            if provider != &url {
                return Err("Continuation belongs to a different provider".into());
            }
            let value: serde_json::Value =
                serde_json::from_slice(data).map_err(|_| "Invalid continuation")?;
            let valid = match Protocol::for_url(&url) {
                Protocol::OpenAi => value["type"] == "reasoning",
                Protocol::Anthropic => matches!(
                    value["type"].as_str(),
                    Some("thinking" | "redacted_thinking")
                ),
            };
            if !valid {
                return Err("Continuation format does not match the provider".into());
            }
        }
    }
    let models = crate::allowed_models(state);
    if !models.is_empty() && !models.contains(&request.model) {
        return Err("Model is not in the configured model list".into());
    }
    Ok(())
}
async fn execute(
    state: crate::PersistedState,
    request: Request,
    events: Option<wire::generation_events::Client>,
) -> ResultData {
    let started = std::time::Instant::now();
    let model = request.model.clone();
    let result = execute_inner(state.clone(), request, events)
        .await
        .unwrap_or_else(ResultData::failed);
    let reported = result.usage.input.is_some() && result.usage.output.is_some();
    let entry = crate::RequestLogEntry {
        id: format!(
            "log-{}",
            chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
        ),
        timestamp: chrono::Utc::now().to_rfc3339(),
        provider: crate::provider_label(&state.provider.base_url),
        model: if result.model.is_empty() {
            model.clone()
        } else {
            result.model.clone()
        },
        status: if matches!(
            result.reason,
            wire::generation_result::FinishReason::Complete
                | wire::generation_result::FinishReason::ToolCalls
        ) {
            "success"
        } else {
            "error"
        }
        .into(),
        path: Protocol::for_url(&state.provider.base_url).path().into(),
        latency: started.elapsed().as_millis() as u64,
        usage: crate::Usage {
            prompt_tokens: result.usage.input.unwrap_or(0),
            cache_read_tokens: result.usage.cache_read,
            cache_write_tokens: result.usage.cache_write,
            completion_tokens: result.usage.output.unwrap_or(0),
            total_tokens: result
                .usage
                .input
                .unwrap_or(0)
                .saturating_add(result.usage.output.unwrap_or(0)),
            reported,
        },
        cost_estimate: Some(result.cost_estimate.clone().unwrap_or_else(|| {
            crate::pricing::estimate(&state.provider.base_url, &model, None, None)
        })),
    };
    if let Err(error) = crate::append_request_log(entry) {
        eprintln!("Could not log conversation: {error}");
    }
    result
}
fn request_headers(
    protocol: Protocol,
    provider: &crate::ProviderSettings,
) -> Result<Vec<(String, String)>, String> {
    let mut headers = crate::provider_request_headers(provider)?;
    if protocol == Protocol::Anthropic {
        headers.push(("anthropic-version".into(), "2023-06-01".into()));
    }
    Ok(headers)
}

pub async fn list_models(state: crate::PersistedState) -> Result<Vec<String>, String> {
    check_saved_connection(&state)?;
    let protocol = Protocol::for_url(&state.provider.base_url);
    let headers = request_headers(protocol, &state.provider)?;
    crate::with_bridge_client(move |bridge| async move {
        let session =
            crate::restore_saved_outbound_session(&bridge, &state.network.saved_token).await?;
        fetch_models(session, protocol, headers).await
    })
    .await
}

async fn fetch_models(
    session: crate::outbound::Client,
    protocol: Protocol,
    headers: Vec<(String, String)>,
) -> Result<Vec<String>, String> {
    #[derive(serde::Deserialize)]
    struct Model {
        id: String,
    }
    #[derive(serde::Deserialize)]
    struct Page {
        data: Vec<Model>,
        #[serde(default)]
        has_more: bool,
        last_id: Option<String>,
    }

    let mut models = std::collections::BTreeSet::new();
    let mut cursors = std::collections::HashSet::new();
    let mut path = String::from("models");
    loop {
        let response = crate::send_provider_request(
            session.clone(),
            crate::outbound::Method::Get,
            &path,
            Vec::new(),
            headers.clone(),
        )
        .await?;
        if !response.status.is_success() {
            return Err(format!("Model listing returned HTTP {}", response.status));
        }
        let page: Page =
            serde_json::from_slice(&response.body).map_err(|_| "Invalid provider model list")?;
        models.extend(
            page.data
                .into_iter()
                .map(|model| model.id)
                .filter(|id| !id.trim().is_empty()),
        );
        if protocol != Protocol::Anthropic || !page.has_more {
            return Ok(models.into_iter().collect());
        }
        let cursor = page
            .last_id
            .filter(|id| !id.is_empty())
            .ok_or("Missing model list cursor")?;
        if cursors.len() >= 100 || !cursors.insert(cursor.clone()) {
            return Err("Provider model pagination did not finish".into());
        }
        let query = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("after_id", &cursor)
            .finish();
        path = format!("models?{query}");
    }
}

async fn execute_inner(
    state: crate::PersistedState,
    request: Request,
    events: Option<wire::generation_events::Client>,
) -> Result<ResultData, String> {
    let protocol = Protocol::for_url(&state.provider.base_url);
    let body = serde_json::to_vec(&request.body(protocol)).map_err(|e| e.to_string())?;
    let headers = request_headers(protocol, &state.provider)?;
    crate::with_bridge_client(move |bridge| async move {
        let session =
            crate::restore_saved_outbound_session(&bridge, &state.network.saved_token).await?;
        consume(
            session,
            protocol,
            body,
            headers,
            request.model,
            crate::normalize_base_url(&state.provider.base_url)?,
            events,
        )
        .await
    })
    .await
}
async fn consume(
    session: sandstorm::outbound_http_session_capnp::outbound_http_session::Client,
    protocol: Protocol,
    body: Vec<u8>,
    headers: Vec<(String, String)>,
    model: String,
    provider_url: String,
    events: Option<wire::generation_events::Client>,
) -> Result<ResultData, String> {
    let (head_tx, head_rx) = oneshot::channel();
    let (body_tx, mut body_rx) = tokio::sync::mpsc::channel(1);
    let mut head_tx = Some(head_tx);
    let send = crate::send_streaming_provider_request(
        session,
        crate::outbound::Method::Post,
        protocol.path(),
        body,
        headers,
        &mut head_tx,
        body_tx,
    );
    let partial = Rc::new(RefCell::new(ResultData::failed("")));
    let partial_reader = partial.clone();
    let read = async move {
        let response = head_rx.await.map_err(|_| "Lost provider headers")??;
        if !response.status.is_success() {
            return Err(format!("Provider returned HTTP {}", response.status));
        }
        if !response
            .headers
            .get("content-type")
            .and_then(|h| h.to_str().ok())
            .is_some_and(|h| h.split(';').next() == Some("text/event-stream"))
        {
            return Err("Provider did not return an event stream".into());
        }
        let mut sse = stream::Sse::default();
        let mut decoder = stream::Decoder::new(protocol, model, provider_url);
        while let Some(chunk) = body_rx.recv().await {
            for value in sse.push(&chunk.map_err(|e| e.to_string())?)? {
                let decoded = decoder.push(value);
                *partial_reader.borrow_mut() = decoder.result.clone();
                for event in decoded? {
                    if let Some(events) = &events {
                        let mut call = events.emit_request();
                        codec::event(call.get().init_event(), &event);
                        call.send()
                            .promise
                            .await
                            .map_err(|e| format!("Event consumer disconnected: {e}"))?;
                    }
                }
            }
        }
        Ok::<_, String>(decoder.finish())
    };
    match futures_util::try_join!(send, read) {
        Ok((_, result)) => Ok(result),
        Err(error) => {
            let mut result = partial.borrow().clone();
            result.reason = wire::generation_result::FinishReason::Failed;
            result.usage.output = None;
            result.cost_estimate = None;
            result.error = error;
            Ok(result)
        }
    }
}

pub async fn test_chat(
    context: AppContext,
    payload: crate::TestChatPayload,
) -> Result<serde_json::Value, String> {
    let state = context.snapshot().await;
    let request = Request {
        model: payload
            .model
            .filter(|m| !m.trim().is_empty())
            .unwrap_or_else(|| state.provider.default_model.clone()),
        instructions: payload.instructions,
        messages: vec![Message {
            assistant: false,
            content: vec![Content::Text {
                text: payload.input,
            }],
        }],
        tools: vec![],
        max_tokens: 4096,
    };
    request.validate()?;
    check_connection(&state, &request)?;
    let result = execute(state, request, None).await;
    let mut json = serde_json::to_value(&result).map_err(|e| e.to_string())?;
    json["finishReason"] = format!("{:?}", result.reason).into();
    Ok(json)
}
