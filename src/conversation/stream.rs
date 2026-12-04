use super::{model::*, wire::generation_result::FinishReason as Reason};
use serde_json::Value;
use std::collections::{HashMap, HashSet};

// Bounds retained data independently of network chunk boundaries.
const LIMIT: usize = 8 * 1024 * 1024;
#[derive(Default)]
pub struct Sse {
    line: Vec<u8>,
    data: Vec<u8>,
    after_cr: bool,
}
impl Sse {
    pub fn push(&mut self, chunk: &[u8]) -> Result<Vec<Value>, String> {
        let mut values = vec![];
        for &byte in chunk {
            if byte == b'\n' && self.after_cr {
                self.after_cr = false;
                continue;
            }
            self.after_cr = byte == b'\r';
            if byte == b'\r' || byte == b'\n' {
                if self.line.is_empty() {
                    if !self.data.is_empty() {
                        if self.data != b"[DONE]\n" {
                            values.push(
                                serde_json::from_slice(&self.data)
                                    .map_err(|_| "Malformed provider SSE JSON")?,
                            );
                        }
                        self.data.clear();
                    }
                } else if let Some(data) = self.line.strip_prefix(b"data:") {
                    self.data
                        .extend_from_slice(data.strip_prefix(b" ").unwrap_or(data));
                    self.data.push(b'\n');
                }
                self.line.clear();
            } else {
                self.line.push(byte);
            }
            if self.line.len() + self.data.len() > LIMIT {
                return Err("Provider SSE event exceeds size limit".into());
            }
        }
        Ok(values)
    }
}

pub struct Decoder {
    protocol: Protocol,
    pub result: ResultData,
    keys: HashMap<String, u32>,
    closed: HashSet<u32>,
    terminal: bool,
    logged_trailing_event: bool,
    retained: usize,
    provider: String,
    requested_model: String,
    thinking: HashMap<String, Value>,
}
fn text(v: &Value, field: &str) -> String {
    v[field].as_str().unwrap_or_default().to_string()
}
impl Decoder {
    pub fn new(protocol: Protocol, model: String, provider: String) -> Self {
        Self {
            protocol,
            requested_model: model.clone(),
            result: ResultData {
                model,
                content: vec![],
                reason: Reason::Unknown,
                cost_estimate: None,
                usage: Usage::default(),
                error: String::new(),
            },
            keys: HashMap::new(),
            closed: HashSet::new(),
            terminal: false,
            logged_trailing_event: false,
            retained: 0,
            provider,
            thinking: HashMap::new(),
        }
    }
    fn start(&mut self, key: String, block: Content, out: &mut Vec<Event>) -> Result<(), String> {
        if self.keys.contains_key(&key) {
            return Err("Duplicate provider content block".into());
        }
        self.retained += serde_json::to_vec(&block).map_err(|e| e.to_string())?.len();
        if self.retained > LIMIT || self.result.content.len() >= 4096 {
            return Err("Generation exceeds content limit".into());
        }
        let index = self.result.content.len() as u32;
        self.keys.insert(key, index);
        self.result.content.push(block.clone());
        out.push(Event::Start(index, block));
        Ok(())
    }
    fn delta(&mut self, key: &str, delta: String, out: &mut Vec<Event>) -> Result<(), String> {
        let index = *self
            .keys
            .get(key)
            .ok_or("Delta for unknown content block")?;
        if self.closed.contains(&index) {
            return Err("Delta after content block ended".into());
        }
        self.retained += delta.len();
        if self.retained > LIMIT {
            return Err("Generation exceeds retained output limit".into());
        }
        match &mut self.result.content[index as usize] {
            Content::Text { text } | Content::Refusal { text } => text.push_str(&delta),
            Content::ToolCall { arguments, .. } => arguments.push_str(&delta),
            _ => return Err("Unexpected output block".into()),
        }
        out.push(Event::Delta(index, delta));
        Ok(())
    }
    fn end(&mut self, key: &str, out: &mut Vec<Event>) -> Result<(), String> {
        let index = *self.keys.get(key).ok_or("End for unknown content block")?;
        if !self.closed.insert(index) {
            return Err("Duplicate block end".into());
        }
        if let Content::ToolCall { arguments, .. } = &mut self.result.content[index as usize] {
            // Anthropic empty-input tools can have no argument deltas.
            if arguments.is_empty() {
                arguments.push_str("{}");
                out.push(Event::Delta(index, "{}".into()));
            }
            if !serde_json::from_str::<Value>(arguments)
                .map_err(|_| "Malformed tool argument JSON")?
                .is_object()
            {
                return Err("Tool arguments are not an object".into());
            }
        }
        out.push(Event::End(index));
        Ok(())
    }
    fn usage(&mut self, u: &Value) {
        let update = |dst: &mut Option<u64>, v: &Value| {
            if let Some(n) = v.as_u64() {
                *dst = Some(n);
            }
        };
        update(&mut self.result.usage.input, &u["input_tokens"]);
        update(&mut self.result.usage.output, &u["output_tokens"]);
        match self.protocol {
            Protocol::OpenAi => {
                let details = &u["input_tokens_details"];
                update(&mut self.result.usage.cache_read, &details["cached_tokens"]);
                update(
                    &mut self.result.usage.cache_write,
                    &details["cache_write_tokens"],
                );
            }
            Protocol::Anthropic => {
                update(
                    &mut self.result.usage.cache_read,
                    &u["cache_read_input_tokens"],
                );
                update(
                    &mut self.result.usage.cache_write,
                    &u["cache_creation_input_tokens"],
                );
            }
        }
    }
    pub fn push(&mut self, v: Value) -> Result<Vec<Event>, String> {
        if self.terminal {
            if !self.logged_trailing_event {
                let kind = v["type"].as_str().unwrap_or("<missing type>");
                let kind: String = kind.chars().take(128).collect();
                eprintln!(
                    "Ignoring trailing {:?} event {kind:?} after {:?}",
                    self.protocol, self.result.reason
                );
                self.logged_trailing_event = true;
            }
            return Ok(Vec::new());
        }
        let mut out = vec![];
        let kind = v["type"].as_str().ok_or("Provider event has no type")?;
        if kind == "error" || kind == "response.failed" {
            self.result.reason = Reason::Failed;
            self.result.error = v.to_string();
            self.terminal = true;
            return Ok(out);
        }
        match self.protocol {
            Protocol::OpenAi => {
                let key = format!("{}:{}", v["output_index"], v["content_index"]);
                let tool_key = format!("tool:{}", v["output_index"]);
                match kind {
                    "response.created" => {
                        if let Some(m) = v["response"]["model"].as_str() {
                            self.result.model = m.into();
                        }
                    }
                    "response.content_part.added" => {
                        let block = match v["part"]["type"].as_str() {
                            Some("output_text") => Content::Text {
                                text: String::new(),
                            },
                            Some("refusal") => Content::Refusal {
                                text: String::new(),
                            },
                            _ => return Err("Unsupported provider output content".into()),
                        };
                        self.start(key, block, &mut out)?;
                    }
                    "response.output_text.delta" | "response.refusal.delta" => {
                        self.delta(&key, text(&v, "delta"), &mut out)?
                    }
                    "response.content_part.done" => self.end(&key, &mut out)?,
                    "response.output_item.added" => match v["item"]["type"].as_str() {
                        Some("function_call") => self.start(
                            tool_key,
                            Content::ToolCall {
                                id: text(&v["item"], "call_id"),
                                name: text(&v["item"], "name"),
                                arguments: String::new(),
                            },
                            &mut out,
                        )?,
                        Some("message" | "reasoning") => {}
                        _ => return Err("Unsupported provider output item".into()),
                    },
                    "response.function_call_arguments.delta" => {
                        self.delta(&tool_key, text(&v, "delta"), &mut out)?
                    }
                    "response.output_item.done" if v["item"]["type"] == "function_call" => {
                        self.end(&tool_key, &mut out)?
                    }
                    "response.output_item.done" if v["item"]["type"] == "reasoning" => {
                        if v["item"]["encrypted_content"].is_string() {
                            let key = format!("reasoning:{}", v["output_index"]);
                            self.start(
                                key.clone(),
                                Content::Continuation {
                                    provider: self.provider.clone(),
                                    model: self.requested_model.clone(),
                                    data: serde_json::to_vec(&v["item"]).unwrap(),
                                },
                                &mut out,
                            )?;
                            self.end(&key, &mut out)?;
                        }
                    }
                    "response.completed" | "response.incomplete" => {
                        self.usage(&v["response"]["usage"]);
                        if let Some(m) = v["response"]["model"].as_str() {
                            self.result.model = m.into();
                        }
                        self.result.cost_estimate = Some(crate::pricing::estimate(
                            &self.provider,
                            &self.result.model,
                            None,
                            Some(&v["response"]),
                        ));
                        self.result.reason = if kind == "response.incomplete" {
                            match v["response"]["incomplete_details"]["reason"].as_str() {
                                Some("max_output_tokens") => Reason::OutputLimit,
                                Some("content_filter") => Reason::Refusal,
                                _ => Reason::Unknown,
                            }
                        } else if self
                            .result
                            .content
                            .iter()
                            .any(|b| matches!(b, Content::Refusal { .. }))
                        {
                            Reason::Refusal
                        } else if self
                            .result
                            .content
                            .iter()
                            .any(|b| matches!(b, Content::ToolCall { .. }))
                        {
                            Reason::ToolCalls
                        } else {
                            Reason::Complete
                        };
                        self.terminal = true;
                    }
                    _ => {} // Protocol metadata and optional reasoning deltas are not visible text.
                }
            }
            Protocol::Anthropic => {
                let key = v["index"].to_string();
                match kind {
                    "message_start" => {
                        self.result.model = text(&v["message"], "model");
                        self.usage(&v["message"]["usage"]);
                    }
                    "content_block_start" => {
                        let b = &v["content_block"];
                        match b["type"].as_str() {
                            Some("text") => {
                                self.start(
                                    key.clone(),
                                    Content::Text {
                                        text: String::new(),
                                    },
                                    &mut out,
                                )?;
                                let initial = text(b, "text");
                                if !initial.is_empty() {
                                    self.delta(&key, initial, &mut out)?;
                                }
                            }
                            Some("tool_use") => self.start(
                                key,
                                Content::ToolCall {
                                    id: text(b, "id"),
                                    name: text(b, "name"),
                                    arguments: String::new(),
                                },
                                &mut out,
                            )?,
                            Some("thinking" | "redacted_thinking") => {
                                self.thinking.insert(key, b.clone());
                            }
                            _ => return Err("Unsupported provider content block".into()),
                        }
                    }
                    "content_block_delta" => {
                        let delta = &v["delta"];
                        if let Some(block) = self.thinking.get_mut(&key) {
                            let (field, value) = match delta["type"].as_str() {
                                Some("thinking_delta") => ("thinking", text(delta, "thinking")),
                                Some("signature_delta") => ("signature", text(delta, "signature")),
                                _ => return Err("Unsupported thinking delta".into()),
                            };
                            self.retained += value.len();
                            if self.retained > LIMIT {
                                return Err("Thinking exceeds content limit".into());
                            }
                            let mut current = text(block, field);
                            current.push_str(&value);
                            block[field] = current.into();
                            return Ok(out);
                        }
                        let value = match delta["type"].as_str() {
                            Some("text_delta") => text(delta, "text"),
                            Some("input_json_delta") => text(delta, "partial_json"),
                            _ => return Err("Unsupported provider content delta".into()),
                        };
                        self.delta(&key, value, &mut out)?;
                    }
                    "content_block_stop" => {
                        if let Some(block) = self.thinking.remove(&key) {
                            self.start(
                                key.clone(),
                                Content::Continuation {
                                    provider: self.provider.clone(),
                                    model: self.requested_model.clone(),
                                    data: serde_json::to_vec(&block).unwrap(),
                                },
                                &mut out,
                            )?;
                        }
                        self.end(&key, &mut out)?;
                    }
                    "message_delta" => {
                        self.usage(&v["usage"]);
                        if let Some(stop) = v["delta"]["stop_reason"].as_str() {
                            self.result.reason = match stop {
                                "end_turn" | "stop_sequence" => Reason::Complete,
                                "tool_use" => Reason::ToolCalls,
                                "max_tokens" => Reason::OutputLimit,
                                "refusal" => Reason::Refusal,
                                _ => Reason::Unknown,
                            };
                        }
                    }
                    "message_stop" => self.terminal = true,
                    _ => {}
                }
            }
        }
        if self.terminal
            && !matches!(
                self.result.reason,
                Reason::Failed | Reason::OutputLimit | Reason::Refusal
            )
            && self.closed.len() != self.result.content.len()
        {
            return Err("Provider completed with unfinished content blocks".into());
        }
        Ok(out)
    }
    pub fn finish(mut self) -> ResultData {
        if !self.terminal {
            self.result.reason = Reason::Failed;
            self.result.usage.output = None;
            self.result.error = "Provider stream ended before completion".into();
        }
        if self.protocol == Protocol::Anthropic {
            self.result.usage.input = self.result.usage.input.and_then(|n| {
                n.checked_add(self.result.usage.cache_read.unwrap_or(0))?
                    .checked_add(self.result.usage.cache_write.unwrap_or(0))
            });
        }
        self.result
    }
}
