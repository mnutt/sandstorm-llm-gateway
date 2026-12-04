use super::wire;
use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum Content {
    Text {
        text: String,
    },
    Image {
        media_type: String,
        data: Vec<u8>,
    },
    ToolCall {
        id: String,
        name: String,
        arguments: String,
    },
    ToolResult {
        call_id: String,
        text: String,
    },
    Refusal {
        text: String,
    },
    Continuation {
        provider: String,
        model: String,
        data: Vec<u8>,
    },
}
#[derive(Clone, Debug)]
pub struct Message {
    pub assistant: bool,
    pub content: Vec<Content>,
}
#[derive(Clone, Debug)]
pub struct Tool {
    pub name: String,
    pub description: String,
    pub schema: Value,
}
#[derive(Clone, Debug)]
pub struct Request {
    pub model: String,
    pub instructions: String,
    pub messages: Vec<Message>,
    pub tools: Vec<Tool>,
    pub max_tokens: u32,
}
#[derive(Clone, Debug, Default, Serialize)]
pub struct Usage {
    pub input: Option<u64>,
    pub output: Option<u64>,
    pub cache_read: Option<u64>,
    pub cache_write: Option<u64>,
}
#[derive(Clone, Debug, Serialize)]
pub struct ResultData {
    pub model: String,
    pub content: Vec<Content>,
    #[serde(skip)]
    pub reason: wire::generation_result::FinishReason,
    #[serde(skip)]
    pub cost_estimate: Option<crate::pricing::CostEstimate>,
    pub usage: Usage,
    pub error: String,
}
impl ResultData {
    pub fn failed(message: impl Into<String>) -> Self {
        Self {
            model: String::new(),
            content: vec![],
            reason: wire::generation_result::FinishReason::Failed,
            cost_estimate: None,
            usage: Usage::default(),
            error: message.into(),
        }
    }
}
#[derive(Clone, Debug)]
pub enum Event {
    Start(u32, Content),
    Delta(u32, String),
    End(u32),
}
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Protocol {
    OpenAi,
    Anthropic,
}
impl Protocol {
    pub fn for_url(url: &str) -> Self {
        if url::Url::parse(url)
            .ok()
            .and_then(|u| u.host_str().map(str::to_owned))
            .as_deref()
            == Some("api.anthropic.com")
        {
            Self::Anthropic
        } else {
            Self::OpenAi
        }
    }
    pub fn path(self) -> &'static str {
        match self {
            Self::OpenAi => "/responses",
            Self::Anthropic => "/messages",
        }
    }
}
impl Request {
    pub fn validate(&self) -> Result<(), String> {
        if self.max_tokens == 0 || self.messages.is_empty() {
            return Err("Messages and a positive output token limit are required".into());
        }
        if self.model.trim().is_empty() {
            return Err("Configure a default model or supply one".into());
        }
        let mut calls = std::collections::HashSet::new();
        let mut pending = std::collections::HashSet::new();
        for message in &self.messages {
            if message.content.is_empty() {
                return Err("Messages must contain content".into());
            }
            for block in &message.content {
                match block {
                    Content::Image { media_type, data } => {
                        if message.assistant
                            || !["image/png", "image/jpeg", "image/webp", "image/gif"]
                                .contains(&media_type.as_str())
                            || data.is_empty()
                        {
                            return Err(
                                "Images must be nonempty user PNG, JPEG, GIF, or WebP content"
                                    .into(),
                            );
                        }
                    }
                    Content::ToolCall {
                        id,
                        name,
                        arguments,
                    } => {
                        if !message.assistant
                            || id.is_empty()
                            || name.is_empty()
                            || !calls.insert(id)
                        {
                            return Err("Invalid or duplicate assistant tool call".into());
                        }
                        if !serde_json::from_str::<Value>(arguments)
                            .map_err(|_| "Invalid tool argument JSON")?
                            .is_object()
                        {
                            return Err("Tool arguments must be a JSON object".into());
                        }
                        pending.insert(id);
                    }
                    Content::ToolResult { call_id, .. } => {
                        if message.assistant || !pending.remove(call_id) {
                            return Err(
                                "Tool results must match an earlier unresolved assistant call"
                                    .into(),
                            );
                        }
                    }
                    Content::Continuation { model, data, .. } => {
                        if !message.assistant || model != &self.model {
                            return Err("Continuation belongs to a different model or role".into());
                        }
                        let value: Value = serde_json::from_slice(data)
                            .map_err(|_| "Invalid continuation JSON")?;
                        if !matches!(
                            value["type"].as_str(),
                            Some("reasoning" | "thinking" | "redacted_thinking")
                        ) {
                            return Err("Invalid continuation block type".into());
                        }
                    }
                    Content::Refusal { .. } => return Err("Refusal blocks are output-only".into()),
                    _ => {}
                }
            }
        }
        if !pending.is_empty() {
            return Err("Supply results for all tool calls before generating again".into());
        }
        let mut names = std::collections::HashSet::new();
        for tool in &self.tools {
            if tool.name.is_empty()
                || !names.insert(&tool.name)
                || !tool.schema.is_object()
                || tool.schema["type"] != "object"
            {
                return Err("Tools need unique names and JSON object schemas".into());
            }
        }
        Ok(())
    }
    pub fn body(&self, protocol: Protocol) -> Value {
        let mut messages = vec![];
        for message in &self.messages {
            let role = if message.assistant {
                "assistant"
            } else {
                "user"
            };
            let mut parts = vec![];
            for block in &message.content {
                let part = match block {
                    Content::Text { text } => match protocol {
                        Protocol::OpenAi => {
                            json!({"type": if message.assistant { "output_text" } else { "input_text" }, "text": text})
                        }
                        Protocol::Anthropic => json!({"type":"text", "text":text}),
                    },
                    Content::Image { media_type, data } => {
                        let data = base64::engine::general_purpose::STANDARD.encode(data);
                        match protocol {
                            Protocol::OpenAi => {
                                json!({"type":"input_image", "image_url":format!("data:{media_type};base64,{data}")})
                            }
                            Protocol::Anthropic => {
                                json!({"type":"image", "source":{"type":"base64", "media_type":media_type,"data":data}})
                            }
                        }
                    }
                    Content::ToolCall {
                        id,
                        name,
                        arguments,
                    } => match protocol {
                        Protocol::OpenAi => {
                            json!({"type":"function_call", "call_id":id, "name":name, "arguments":arguments})
                        }
                        Protocol::Anthropic => {
                            json!({"type":"tool_use", "id":id, "name":name, "input":serde_json::from_str::<Value>(arguments).expect("validated JSON")})
                        }
                    },
                    Content::ToolResult { call_id, text } => match protocol {
                        Protocol::OpenAi => {
                            json!({"type":"function_call_output", "call_id":call_id, "output":text})
                        }
                        Protocol::Anthropic => {
                            json!({"type":"tool_result", "tool_use_id":call_id, "content":text})
                        }
                    },
                    Content::Continuation { data, .. } => {
                        serde_json::from_slice(data).expect("validated continuation")
                    }
                    Content::Refusal { .. } => unreachable!("validated input"),
                };
                if protocol == Protocol::OpenAi
                    && matches!(
                        block,
                        Content::ToolCall { .. }
                            | Content::ToolResult { .. }
                            | Content::Continuation { .. }
                    )
                {
                    if !parts.is_empty() {
                        messages.push(json!({"role":role,"content":std::mem::take(&mut parts)}));
                    }
                    messages.push(part);
                } else {
                    parts.push(part);
                }
            }
            if !parts.is_empty() {
                messages.push(json!({"role":role,"content":parts}));
            }
        }
        let tools: Vec<_> = self.tools.iter().map(|t| match protocol {
            Protocol::OpenAi => json!({"type":"function", "name":t.name,"description":t.description,"parameters":t.schema,"strict":false}),
            Protocol::Anthropic => json!({"name":t.name,"description":t.description,"input_schema":t.schema}),
        }).collect();
        match protocol {
            Protocol::OpenAi => {
                json!({"model":self.model,"instructions":self.instructions,"input":messages,
                "tools":tools,"max_output_tokens":self.max_tokens,"stream":true,"store":false,"include":["reasoning.encrypted_content"]})
            }
            Protocol::Anthropic => {
                json!({"model":self.model,"system":self.instructions,"messages":messages,
                "tools":tools,"max_tokens":self.max_tokens,"stream":true})
            }
        }
    }
}
