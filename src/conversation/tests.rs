use super::*;
use sandstorm::{
    outbound_http_session_capnp::outbound_http_session as outbound, util_capnp::byte_stream,
};
use serde_json::{json, Value};
use std::cell::Cell;
use wire::generation_result::FinishReason as Reason;
fn request() -> Request {
    Request {
        model: "model".into(),
        instructions: "Be concise".into(),
        max_tokens: 100,
        messages: vec![Message {
            assistant: false,
            content: vec![Content::Text {
                text: "Hello".into(),
            }],
        }],
        tools: vec![],
    }
}
fn events(protocol: Protocol) -> Vec<Value> {
    match protocol {
        Protocol::OpenAi => vec![
            json!({"type":"response.created","response":{"model":"model"}}),
            json!({"type":"response.content_part.added","output_index":0,"content_index":0,"part":{"type":"output_text"}}),
            json!({"type":"response.output_text.delta","output_index":0,"content_index":0,"delta":"héllo"}),
            json!({"type":"response.content_part.done","output_index":0,"content_index":0}),
            json!({"type":"response.completed","response":{"model":"model","usage":{"input_tokens":15,"output_tokens":3,"input_tokens_details":{"cached_tokens":5}}}}),
        ],
        Protocol::Anthropic => vec![
            json!({"type":"message_start","message":{"model":"model","usage":{"input_tokens":10,"output_tokens":1,"cache_read_input_tokens":5,"cache_creation_input_tokens":0}}}),
            json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"héllo"}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":3}}),
            json!({"type":"message_stop"}),
        ],
    }
}
fn decoded(protocol: Protocol, values: Vec<Value>) -> (ResultData, Vec<Event>) {
    let mut decoder = stream::Decoder::new(protocol, "model".into(), "https://provider/v1".into());
    let mut emitted = vec![];
    for value in values {
        emitted.extend(decoder.push(value).unwrap());
    }
    (decoder.finish(), emitted)
}
#[test]
fn openai_completion_forwards_cache_writes_and_prices_the_reported_tier() {
    let mut decoder = stream::Decoder::new(
        Protocol::OpenAi,
        "gpt-6.2-sol".into(),
        "https://api.openai.com/v1".into(),
    );
    decoder
        .push(json!({"type":"response.completed","response":{
            "service_tier":"priority","usage":{"input_tokens":1000,"output_tokens":20,
            "input_tokens_details":{"cached_tokens":600,"cache_write_tokens":100,
            "cache_write_tokens_details":{"ttl_30m_tokens":40,"ttl_12h_tokens":60}}}
        }}))
        .unwrap();
    let result = decoder.finish();
    let mut message = capnp::message::Builder::new_default();
    codec::result(message.init_root(), &result);
    let usage = message
        .get_root_as_reader::<wire::generation_result::Reader>()
        .unwrap()
        .get_usage()
        .unwrap();
    assert!(matches!(
        usage.get_cache_write_tokens().unwrap().which().unwrap(),
        wire::optional_count::Value(100)
    ));
    assert!((result.cost_estimate.unwrap().usd.unwrap() - 0.00252).abs() < 1e-12);
}

#[test]
fn providers_share_text_events_usage_and_unknown_is_not_zero() {
    for protocol in [Protocol::OpenAi, Protocol::Anthropic] {
        let (result, events) = decoded(protocol, events(protocol));
        assert_eq!(result.reason, Reason::Complete);
        assert_eq!(result.usage.input, Some(15));
        assert_eq!(result.usage.output, Some(3));
        assert_eq!(result.usage.cache_read, Some(5));
        assert_eq!(
            result.content,
            vec![Content::Text {
                text: "héllo".into()
            }]
        );
        assert!(matches!(
            &events[..],
            [Event::Start(0, _), Event::Delta(0, _), Event::End(0)]
        ));
    }
    let mut message = capnp::message::Builder::new_default();
    let mut result = ResultData::failed("failure");
    result.usage.output = Some(0);
    codec::result(message.init_root(), &result);
    let r = message
        .get_root_as_reader::<wire::generation_result::Reader>()
        .unwrap();
    assert!(matches!(
        r.get_usage()
            .unwrap()
            .get_input_tokens()
            .unwrap()
            .which()
            .unwrap(),
        wire::optional_count::Unknown(())
    ));
    assert!(matches!(
        r.get_usage()
            .unwrap()
            .get_output_tokens()
            .unwrap()
            .which()
            .unwrap(),
        wire::optional_count::Value(0)
    ));
}
#[test]
fn request_mapping_preserves_tool_round_trips_and_images() {
    let mut r = request();
    r.messages[0].content.push(Content::Image {
        media_type: "image/png".into(),
        data: vec![1, 2, 3],
    });
    r.messages.push(Message {
        assistant: true,
        content: vec![Content::ToolCall {
            id: "call1".into(),
            name: "lookup".into(),
            arguments: "{\"x\":1}".into(),
        }],
    });
    r.messages.push(Message {
        assistant: false,
        content: vec![Content::ToolResult {
            call_id: "call1".into(),
            text: "found".into(),
        }],
    });
    r.tools.push(Tool {
        name: "lookup".into(),
        description: "Lookup".into(),
        schema: json!({"type":"object","properties":{"x":{"type":"number"}}}),
    });
    r.validate().unwrap();
    let a = r.body(Protocol::Anthropic);
    let o = r.body(Protocol::OpenAi);
    assert_eq!(a["system"], o["instructions"]);
    assert_eq!(a["max_tokens"], o["max_output_tokens"]);
    assert_eq!(a["messages"][0]["content"][1]["source"]["data"], "AQID");
    assert_eq!(
        o["input"][0]["content"][1]["image_url"],
        "data:image/png;base64,AQID"
    );
    assert_eq!(a["messages"][1]["content"][0]["input"], json!({"x":1}));
    assert_eq!(o["input"][1]["call_id"], "call1");
    assert_eq!(o["input"][2]["type"], "function_call_output");
    r.messages.pop();
    assert!(r.validate().is_err());
}
#[test]
fn later_json_events_preserve_the_first_terminal_result() {
    for protocol in [Protocol::OpenAi, Protocol::Anthropic] {
        let mut complete = events(protocol);
        let failure = match protocol {
            Protocol::OpenAi => {
                json!({"type":"response.failed","response":{"error":{"message":"quota exceeded"}}})
            }
            Protocol::Anthropic => json!({"type":"error","error":{"message":"quota exceeded"}}),
        };
        let terminal = complete.last().unwrap().clone();
        complete.extend([failure.clone(), terminal.clone()]);
        let (result, emitted) = decoded(protocol, complete);
        assert_eq!(result.reason, Reason::Complete);
        assert!(result.error.is_empty());
        assert_eq!(result.usage.output, Some(3));
        assert_eq!(emitted.len(), 3);

        let (result, emitted) = decoded(
            protocol,
            vec![failure.clone(), terminal, json!({"type":"ping"})],
        );
        assert_eq!(result.reason, Reason::Failed);
        assert_eq!(result.error, failure.to_string());
        assert!(emitted.is_empty());
    }
}
#[test]
fn fragmented_utf8_sse_and_truncated_streams() {
    for protocol in [Protocol::OpenAi, Protocol::Anthropic] {
        let input = events(protocol)
            .iter()
            .map(|v| format!("event: ignored\r\ndata: {v}\r\n\r\n"))
            .collect::<String>();
        let mut sse = stream::Sse::default();
        let mut parsed = vec![];
        for byte in input.bytes() {
            parsed.extend(sse.push(&[byte]).unwrap());
        }
        assert_eq!(parsed, events(protocol));
        let mut partial = events(protocol);
        partial.pop();
        assert_eq!(decoded(protocol, partial).0.reason, Reason::Failed);
    }
    assert!(stream::Sse::default()
        .push(&vec![b'x'; 8 * 1024 * 1024 + 1])
        .is_err());
}
#[test]
fn tool_arguments_stream_and_stop_reasons() {
    let (r, _) = decoded(
        Protocol::Anthropic,
        vec![
            json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"c","name":"lookup","input":{}}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"x\":"}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"1}"}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_delta","delta":{"stop_reason":"tool_use"}}),
            json!({"type":"message_stop"}),
        ],
    );
    assert_eq!(r.reason, Reason::ToolCalls);
    assert!(matches!(&r.content[0],Content::ToolCall{arguments,..} if arguments=="{\"x\":1}"));
    for (stop, reason) in [
        ("max_tokens", Reason::OutputLimit),
        ("refusal", Reason::Refusal),
        ("something_new", Reason::Unknown),
    ] {
        let (r, _) = decoded(
            Protocol::Anthropic,
            vec![
                json!({"type":"message_delta","delta":{"stop_reason":stop}}),
                json!({"type":"message_stop"}),
            ],
        );
        assert_eq!(r.reason, reason);
    }
    let (r, _) = decoded(
        Protocol::Anthropic,
        vec![json!({"type":"error","error":{"type":"overloaded_error"}})],
    );
    assert_eq!(r.reason, Reason::Failed);
}
#[test]
fn unsupported_features_and_malformed_requests_fail_before_work() {
    let mut m = capnp::message::Builder::new_default();
    let mut r = m.init_root::<wire::generate_request::Builder>();
    r.reborrow()
        .init_required_features(1)
        .set(0, "hosted-tools");
    assert!(codec::read_request(r.into_reader(), "model")
        .unwrap_err()
        .to_string()
        .contains("Unsupported"));
    let mut r = request();
    r.max_tokens = 0;
    assert!(r.validate().is_err());
    r = request();
    r.tools.push(Tool {
        name: "x".into(),
        description: "".into(),
        schema: json!([]),
    });
    assert!(r.validate().is_err());
}
#[test]
fn thinking_continuation_is_preserved_and_bound_to_destination() {
    let (result, _) = decoded(
        Protocol::Anthropic,
        vec![
            json!({"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"thought"}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"signed"}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_delta","delta":{"stop_reason":"end_turn"}}),
            json!({"type":"message_stop"}),
        ],
    );
    let mut r = request();
    r.messages.push(Message {
        assistant: true,
        content: result.content,
    });
    r.validate().unwrap();
    assert_eq!(
        r.body(Protocol::Anthropic)["messages"][1]["content"][0]["signature"],
        "signed"
    );
    let mut state = crate::PersistedState::default();
    state.provider.default_model = "model".into();
    state.network.saved_token = "token".into();
    state.network.base_url = state.provider.base_url.clone();
    assert!(check_connection(&state, &r)
        .unwrap_err()
        .contains("different provider"));
}

struct Sink {
    seen: Rc<RefCell<Vec<String>>>,
    stall: bool,
}
impl wire::generation_events::Server for Sink {
    async fn emit(
        self: Rc<Self>,
        p: wire::generation_events::EmitParams,
        _: wire::generation_events::EmitResults,
    ) -> capnp::Result<()> {
        let event = p.get()?.get_event()?;
        let kind = match event.which()? {
            wire::generation_event::Start(_) => "start",
            wire::generation_event::Delta(_) => "delta",
            wire::generation_event::End(_) => "end",
            wire::generation_event::Complete(_) => "complete",
        };
        self.seen.borrow_mut().push(kind.into());
        if self.stall {
            std::future::pending::<()>().await;
        }
        Ok(())
    }
}
#[tokio::test(flavor = "current_thread")]
async fn generation_cancels_stalled_completion_and_finish_is_repeatable() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let seen = Rc::new(RefCell::new(vec![]));
            let events = capnp_rpc::new_client(Sink {
                seen: seen.clone(),
                stall: true,
            });
            let generation = start_generation(async { ResultData::failed("test") }, Some(events));
            let finish = generation.finish_request().send().promise;
            for _ in 0..5 {
                tokio::task::yield_now().await;
            }
            assert_eq!(&*seen.borrow(), &["complete"]);
            generation.cancel_request().send().promise.await.unwrap();
            let response = finish.await.unwrap();
            assert_eq!(
                response
                    .get()
                    .unwrap()
                    .get_result()
                    .unwrap()
                    .get_finish_reason()
                    .unwrap(),
                Reason::Cancelled
            );
            let response = generation.finish_request().send().promise.await.unwrap();
            assert_eq!(
                response
                    .get()
                    .unwrap()
                    .get_result()
                    .unwrap()
                    .get_finish_reason()
                    .unwrap(),
                Reason::Cancelled
            );
        })
        .await;
}
struct MockProvider {
    protocol: Protocol,
    dropped: Rc<Cell<bool>>,
}
struct Upload {
    task: RefCell<Option<tokio::task::JoinHandle<()>>>,
    dropped: Rc<Cell<bool>>,
}
impl Drop for Upload {
    fn drop(&mut self) {
        self.dropped.set(true);
        if let Some(t) = self.task.get_mut().take() {
            t.abort();
        }
    }
}
impl byte_stream::Server for Upload {
    async fn write(
        self: Rc<Self>,
        _: byte_stream::WriteParams,
        _: byte_stream::WriteResults,
    ) -> capnp::Result<()> {
        Ok(())
    }
    async fn done(
        self: Rc<Self>,
        _: byte_stream::DoneParams,
        _: byte_stream::DoneResults,
    ) -> capnp::Result<()> {
        Ok(())
    }
    async fn expect_size(
        self: Rc<Self>,
        _: byte_stream::ExpectSizeParams,
        _: byte_stream::ExpectSizeResults,
    ) -> capnp::Result<()> {
        Ok(())
    }
}
impl outbound::request_stream::Server for Upload {
    async fn get_response(
        self: Rc<Self>,
        _: outbound::request_stream::GetResponseParams,
        mut r: outbound::request_stream::GetResponseResults,
    ) -> capnp::Result<()> {
        r.get().set_status_code(200);
        let mut h = r.get().init_headers(1);
        let mut h = h.reborrow().get(0);
        h.set_name("content-type");
        h.set_value("text/event-stream");
        Ok(())
    }
}
impl outbound::Server for MockProvider {
    async fn request_streaming(
        self: Rc<Self>,
        p: outbound::RequestStreamingParams,
        mut r: outbound::RequestStreamingResults,
    ) -> capnp::Result<()> {
        let params = p.get()?;
        let path = params.get_path()?.to_str()?;
        let body = if params.get_method()? == outbound::Method::Get {
            match (self.protocol, path) {
                (Protocol::OpenAi, "models") => json!({"data":[{"id":"b"},{"id":"a"}]}),
                (Protocol::Anthropic, "models") => {
                    json!({"data":[{"id":"b"}],"last_id":"b/c","has_more":true})
                }
                (Protocol::Anthropic, "models?after_id=b%2Fc") => {
                    json!({"data":[{"id":"a"},{"id":"b"}],"has_more":false})
                }
                _ => panic!("Unexpected model list path {path}"),
            }
            .to_string()
        } else {
            assert_eq!(path, self.protocol.path().trim_start_matches('/'));
            events(self.protocol)
                .iter()
                .map(|value| format!("data: {value}\n\n"))
                .collect()
        };
        let sink = params.get_response_stream()?;
        let task = tokio::task::spawn_local(async move {
            // Exercise arbitrary transport fragmentation, including UTF-8.
            for chunk in body.as_bytes().chunks(7) {
                let mut call = sink.write_request();
                call.get().set_data(chunk);
                if call.send().promise.await.is_err() {
                    return;
                }
            }
            let _ = sink.done_request().send().promise.await;
        });
        r.get().set_request_stream(capnp_rpc::new_client(Upload {
            task: RefCell::new(Some(task)),
            dropped: self.dropped.clone(),
        }));
        Ok(())
    }
}
#[tokio::test(flavor = "current_thread")]
async fn lists_models_over_saved_session_and_follows_anthropic_pages() {
    tokio::task::LocalSet::new()
        .run_until(async {
            for protocol in [Protocol::OpenAi, Protocol::Anthropic] {
                let session = capnp_rpc::new_client(MockProvider {
                    protocol,
                    dropped: Rc::new(Cell::new(false)),
                });
                assert_eq!(
                    fetch_models(session, protocol, vec![]).await.unwrap(),
                    ["a", "b"]
                );
            }
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn both_providers_run_through_outgoing_http_and_native_events() {
    tokio::task::LocalSet::new()
        .run_until(async {
            for protocol in [Protocol::OpenAi, Protocol::Anthropic] {
                let dropped = Rc::new(Cell::new(false));
                let session = capnp_rpc::new_client(MockProvider {
                    protocol,
                    dropped: dropped.clone(),
                });
                let seen = Rc::new(RefCell::new(vec![]));
                let events = capnp_rpc::new_client(Sink {
                    seen: seen.clone(),
                    stall: false,
                });
                let result = tokio::time::timeout(
                    std::time::Duration::from_secs(2),
                    consume(
                        session,
                        protocol,
                        b"{}".to_vec(),
                        vec![],
                        "model".into(),
                        "https://provider/v1".into(),
                        Some(events),
                    ),
                )
                .await
                .unwrap()
                .unwrap();
                assert_eq!(result.reason, Reason::Complete);
                assert!(dropped.get());
                assert_eq!(&*seen.borrow(), &["start", "delta", "end"]);
            }
        })
        .await;
}
#[tokio::test(flavor = "current_thread")]
async fn capability_save_restore_and_profile_use_native_interface() {
    use sandstorm::sandstorm_http_bridge_capnp::app_hooks;
    let context = crate::AppContext {
        state: std::sync::Arc::new(tokio::sync::Mutex::new(crate::PersistedState::default())),
    };
    let client = provider(context.clone());
    let persistent: app_persistent::Client<capnp::text::Owned> = client.clone().cast_to();
    let saved = persistent.save_request().send().promise.await.unwrap();
    let id = saved.get().unwrap().get_object_id().unwrap();
    assert_eq!(id, OBJECT_ID);
    assert_eq!(
        saved
            .get()
            .unwrap()
            .get_label()
            .unwrap()
            .get_default_text()
            .unwrap(),
        wire::PROVIDER_TITLE
    );
    let hooks: app_hooks::Client<capnp::text::Owned> =
        capnp_rpc::new_client(bridge::Hooks { context });
    let mut restore = hooks.restore_request();
    restore.get().set_object_id(id).unwrap();
    let response = restore.send().promise.await.unwrap();
    let restored = response
        .get()
        .unwrap()
        .get_cap()
        .get_as_capability::<wire::conversation_provider::Client>()
        .unwrap();
    let info = restored.describe_request().send().promise.await.unwrap();
    assert!(info
        .get()
        .unwrap()
        .get_info()
        .unwrap()
        .get_features()
        .unwrap()
        .get_tools());
    let mut invalid = hooks.restore_request();
    invalid.get().set_object_id("unknown").unwrap();
    assert!(invalid.send().promise.await.is_err());
    let mut message = capnp::message::Builder::new_default();
    bridge::descriptor(message.init_root());
    let descriptor = message
        .get_root_as_reader::<crate::powerbox_capnp::powerbox_descriptor::Reader>()
        .unwrap();
    let tag = descriptor.get_tags().unwrap().get(0);
    let info = tag.get_display_info().unwrap();
    assert_eq!(
        info.get_title().unwrap().get_default_text().unwrap(),
        wire::PROVIDER_TITLE
    );
    assert_eq!(
        info.get_verb_phrase().unwrap().get_default_text().unwrap(),
        wire::PROVIDER_VERB_PHRASE
    );
    assert_eq!(
        info.get_description().unwrap().get_default_text().unwrap(),
        wire::PROVIDER_DESCRIPTION
    );
    use capnp::traits::HasTypeId;
    assert_eq!(tag.get_id(), wire::conversation_provider::Client::TYPE_ID);
}

#[tokio::test(flavor = "current_thread")]
async fn dropping_generation_cancels_upstream_with_stalled_consumer() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dropped = Rc::new(Cell::new(false));
            let session = capnp_rpc::new_client(MockProvider {
                protocol: Protocol::OpenAi,
                dropped: dropped.clone(),
            });
            let seen = Rc::new(RefCell::new(vec![]));
            let sink: wire::generation_events::Client = capnp_rpc::new_client(Sink {
                seen: seen.clone(),
                stall: true,
            });
            let callback = sink.clone();
            let generation = start_generation(
                async move {
                    consume(
                        session,
                        Protocol::OpenAi,
                        b"{}".to_vec(),
                        vec![],
                        "model".into(),
                        "https://provider/v1".into(),
                        Some(callback),
                    )
                    .await
                    .unwrap()
                },
                Some(sink),
            );
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                while seen.borrow().is_empty() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert!(!dropped.get());
            drop(generation);
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                while !dropped.get() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        })
        .await;
}

#[test]
fn openai_tool_stream_preserves_reasoning_and_requested_alias() {
    let (result, events) = decoded(
        Protocol::OpenAi,
        vec![
            json!({"type":"response.created","response":{"model":"model-snapshot"}}),
            json!({"type":"response.output_item.added","output_index":0,"item":{"type":"reasoning"}}),
            json!({"type":"response.output_item.done","output_index":0,"item":{"type":"reasoning","id":"rs_1","summary":[],"encrypted_content":"opaque"}}),
            json!({"type":"response.output_item.added","output_index":1,"item":{"type":"function_call","call_id":"c","name":"lookup","arguments":""}}),
            json!({"type":"response.function_call_arguments.delta","output_index":1,"delta":"{\"x\":"}),
            json!({"type":"response.function_call_arguments.delta","output_index":1,"delta":"1}"}),
            json!({"type":"response.output_item.done","output_index":1,"item":{"type":"function_call"}}),
            json!({"type":"response.completed","response":{"model":"model-snapshot","usage":{"input_tokens":1,"output_tokens":2}}}),
        ],
    );
    assert_eq!(result.reason, Reason::ToolCalls);
    assert_eq!(result.model, "model-snapshot");
    assert!(matches!(&result.content[0],Content::Continuation {model,..} if model=="model"));
    assert!(matches!(
        &events[..],
        [
            Event::Start(0, _),
            Event::End(0),
            Event::Start(1, _),
            Event::Delta(1, _),
            Event::Delta(1, _),
            Event::End(1)
        ]
    ));
    let mut request = request();
    request.messages.push(Message {
        assistant: true,
        content: result.content,
    });
    request.messages.push(Message {
        assistant: false,
        content: vec![Content::ToolResult {
            call_id: "c".into(),
            text: "found".into(),
        }],
    });
    request.validate().unwrap();
    let body = request.body(Protocol::OpenAi);
    assert_eq!(body["input"][1]["encrypted_content"], "opaque");
    assert_eq!(body["input"][2]["type"], "function_call");
    assert_eq!(body["input"][3]["type"], "function_call_output");
}

#[test]
fn stream_rejects_duplicate_blocks_and_deltas_after_end() {
    let mut decoder = stream::Decoder::new(Protocol::Anthropic, "model".into(), "url".into());
    let start =
        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}});
    decoder.push(start.clone()).unwrap();
    assert!(decoder.push(start).is_err());
    decoder
        .push(json!({"type":"content_block_stop","index":0}))
        .unwrap();
    assert!(decoder.push(json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"late"}})).is_err());
}

#[test]
fn ollama_responses_tool_round_trip() {
    // Synthetic fixture following Ollama's openai/responses.go event sequence;
    // not a recording of a live model invocation.
    let reasoning = json!({"id":"rs_local", "type":"reasoning",
        "summary":[{"type":"summary_text","text":"Use the lookup tool."}],
        "encrypted_content":"Use the lookup tool."});
    let call = json!({"id":"fc_local","type":"function_call","status":"completed",
        "call_id":"local_call","name":"lookup","arguments":"{\"city\":\"Paris\"}"});
    let (result, _) = decoded(
        Protocol::OpenAi,
        vec![
            json!({"type":"response.created","response":{"model":"model"}}),
            json!({"type":"response.output_item.added","output_index":0,"item":{"id":"rs_local","type":"reasoning","summary":[]}}),
            json!({"type":"response.reasoning_summary_text.delta","output_index":0,"summary_index":0,"delta":"Use the lookup tool."}),
            json!({"type":"response.reasoning_summary_text.done","output_index":0,"summary_index":0,"text":"Use the lookup tool."}),
            json!({"type":"response.output_item.done","output_index":0,"item":reasoning}),
            json!({"type":"response.output_item.added","output_index":1,"item":{"id":"fc_local","type":"function_call","call_id":"local_call","name":"lookup","arguments":"","status":"in_progress"}}),
            json!({"type":"response.function_call_arguments.delta","output_index":1,"delta":"{\"city\":\"Paris\"}"}),
            json!({"type":"response.function_call_arguments.done","output_index":1,"arguments":"{\"city\":\"Paris\"}"}),
            json!({"type":"response.output_item.done","output_index":1,"item":call}),
            json!({"type":"response.completed","response":{"model":"model","status":"completed","output":[reasoning,call],"usage":{"input_tokens":25,"output_tokens":12}}}),
        ],
    );
    assert_eq!(result.reason, Reason::ToolCalls);
    assert_eq!(result.content.len(), 2);
    assert_eq!(result.usage.input, Some(25));
    assert_eq!(result.usage.output, Some(12));
    assert!(
        matches!(&result.content[1], Content::ToolCall { arguments, .. } if arguments == "{\"city\":\"Paris\"}")
    );
    let mut next = request();
    next.messages.push(Message {
        assistant: true,
        content: result.content,
    });
    next.messages.push(Message {
        assistant: false,
        content: vec![Content::ToolResult {
            call_id: "local_call".into(),
            text: "Sunny".into(),
        }],
    });
    next.validate().unwrap();
    let body = next.body(Protocol::OpenAi);
    assert_eq!(body["input"][1], reasoning);
    assert_eq!(body["input"][3]["call_id"], "local_call");
    assert_eq!(body["input"][3]["output"], "Sunny");
    assert_eq!(body["store"], false);
    assert!(body.get("previous_response_id").is_none());
}

/// Run inside a configured development grain, where /tmp/sandstorm-api and
/// /var/llm-gateway/app-state.json refer to the real bridge and saved grant.
#[tokio::test(flavor = "current_thread")]
#[ignore = "requires a development grain connected to a local Ollama model"]
async fn live_ollama_through_sandstorm() {
    tokio::task::LocalSet::new()
        .run_until(live_ollama_checks())
        .await;
}

async fn live_ollama_checks() {
    let state = crate::load_state().expect("run inside a configured grain");
    assert_eq!(state.provider.authentication, crate::Authentication::None);
    let mut request = request();
    request.model = state.provider.default_model.clone();
    request.max_tokens = 512;
    request.instructions = "Be concise. /no_think".into();
    request.messages[0].content = vec![Content::Text {
        text: "Say hello in one short sentence. /no_think".into(),
    }];
    check_connection(&state, &request).unwrap();
    let seen = Rc::new(RefCell::new(vec![]));
    let sink = capnp_rpc::new_client(Sink {
        seen: seen.clone(),
        stall: false,
    });
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(150),
        execute(state.clone(), request.clone(), Some(sink)),
    )
    .await
    .unwrap();
    assert_eq!(result.reason, Reason::Complete, "{result:?}");
    assert!(result
        .content
        .iter()
        .any(|c| matches!(c, Content::Text {text} if !text.is_empty())));
    assert!(seen.borrow().iter().any(|e| e == "delta"));
    println!("PASS live text streaming, usage {:?}", result.usage);

    request.tools = vec![Tool {
        name: "get_weather".into(),
        description: "Get current weather for a city.".into(),
        schema: json!({"type":"object","properties":{"city":{"type":"string"}},"required":["city"]}),
    }];
    request.messages[0].content = vec![Content::Text {
        text: "Call get_weather for Paris now. Do not guess the weather. /no_think".into(),
    }];
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(150),
        execute(state.clone(), request.clone(), None),
    )
    .await
    .unwrap();
    assert_eq!(result.reason, Reason::ToolCalls, "{result:?}");
    let replies: Vec<_> = result
        .content
        .iter()
        .filter_map(|c| match c {
            Content::ToolCall {
                id,
                name,
                arguments,
            } => {
                assert_eq!(name, "get_weather");
                let args: Value = serde_json::from_str(arguments).unwrap();
                assert!(args["city"]
                    .as_str()
                    .unwrap()
                    .to_lowercase()
                    .contains("paris"));
                Some(Content::ToolResult {
                    call_id: id.clone(),
                    text: "Paris: sunny, 19 degrees Celsius.".into(),
                })
            }
            _ => None,
        })
        .collect();
    assert!(!replies.is_empty());
    request.messages.push(Message {
        assistant: true,
        content: result.content,
    });
    request.messages.push(Message {
        assistant: false,
        content: replies,
    });
    request.validate().unwrap();
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(150),
        execute(state.clone(), request.clone(), None),
    )
    .await
    .unwrap();
    assert_eq!(result.reason, Reason::Complete, "{result:?}");
    assert!(result
        .content
        .iter()
        .any(|c| matches!(c, Content::Text {text} if !text.is_empty())));
    println!("PASS live tool call and result replay");

    request.tools.clear();
    request.messages.truncate(1);
    request.max_tokens = 4096;
    request.messages[0].content = vec![Content::Text {
        text: "Count from 1 to 1000, one number per line. /no_think".into(),
    }];
    let seen = Rc::new(RefCell::new(vec![]));
    let sink: wire::generation_events::Client = capnp_rpc::new_client(Sink {
        seen: seen.clone(),
        stall: false,
    });
    let generation = start_generation(execute(state, request, Some(sink.clone())), Some(sink));
    tokio::time::timeout(std::time::Duration::from_secs(150), async {
        while !seen.borrow().iter().any(|e| e == "delta") {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("live generation must emit before cancellation");
    generation.cancel_request().send().promise.await.unwrap();
    let finished = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        generation.finish_request().send().promise,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        finished
            .get()
            .unwrap()
            .get_result()
            .unwrap()
            .get_finish_reason()
            .unwrap(),
        Reason::Cancelled
    );
    println!("PASS cancellation after live output (provider compute reclamation not measured)");
}
