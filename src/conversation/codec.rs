use super::{model::*, wire};
use capnp::Result;
fn string(v: capnp::Result<capnp::text::Reader<'_>>) -> Result<String> {
    Ok(v?.to_str()?.into())
}
pub fn read_request(r: wire::generate_request::Reader<'_>, default: &str) -> Result<Request> {
    for feature in r.get_required_features()? {
        if !["text", "images", "tools", "streaming"].contains(&feature?.to_str()?) {
            return Err(capnp::Error::failed("Unsupported required feature".into()));
        }
    }
    let mut messages = vec![];
    for message in r.get_messages()? {
        let mut content = vec![];
        for block in message.get_content()? {
            content.push(match block.which()? {
                wire::content::Text(t) => Content::Text { text: string(t)? },
                wire::content::Image(i) => {
                    let i = i?;
                    Content::Image {
                        media_type: string(i.get_media_type())?,
                        data: i.get_data()?.to_vec(),
                    }
                }
                wire::content::ToolCall(c) => {
                    let c = c?;
                    Content::ToolCall {
                        id: string(c.get_id())?,
                        name: string(c.get_name())?,
                        arguments: string(c.get_arguments())?,
                    }
                }
                wire::content::ToolResult(t) => {
                    let t = t?;
                    Content::ToolResult {
                        call_id: string(t.get_call_id())?,
                        text: string(t.get_text())?,
                    }
                }
                wire::content::Continuation(c) => {
                    let c = c?;
                    Content::Continuation {
                        provider: string(c.get_provider())?,
                        model: string(c.get_model())?,
                        data: c.get_data()?.to_vec(),
                    }
                }
                wire::content::Refusal(t) => Content::Refusal { text: string(t)? },
            });
        }
        messages.push(Message {
            assistant: message.get_role()? == wire::message::Role::Assistant,
            content,
        });
    }
    let mut tools = vec![];
    for tool in r.get_tools()? {
        tools.push(Tool {
            name: string(tool.get_name())?,
            description: string(tool.get_description())?,
            schema: serde_json::from_str(tool.get_input_schema()?.to_str()?)
                .map_err(|_| capnp::Error::failed("Invalid tool schema JSON".into()))?,
        });
    }
    let model = string(r.get_model())?;
    let request = Request {
        model: if model.trim().is_empty() {
            default.into()
        } else {
            model
        },
        instructions: string(r.get_instructions())?,
        messages,
        tools,
        max_tokens: r.get_max_output_tokens(),
    };
    request.validate().map_err(capnp::Error::failed)?;
    Ok(request)
}
pub fn content(mut b: wire::content::Builder<'_>, c: &Content) {
    match c {
        Content::Continuation {
            provider,
            model,
            data,
        } => {
            let mut c = b.init_continuation();
            c.set_provider(provider);
            c.set_model(model);
            c.set_data(data);
        }
        Content::Text { text } => b.set_text(text),
        Content::Refusal { text } => b.set_refusal(text),
        Content::Image { media_type, data } => {
            let mut i = b.init_image();
            i.set_media_type(media_type);
            i.set_data(data);
        }
        Content::ToolCall {
            id,
            name,
            arguments,
        } => {
            let mut t = b.init_tool_call();
            t.set_id(id);
            t.set_name(name);
            t.set_arguments(arguments);
        }
        Content::ToolResult { call_id, text } => {
            let mut t = b.init_tool_result();
            t.set_call_id(call_id);
            t.set_text(text);
        }
    }
}
fn count(mut b: wire::optional_count::Builder<'_>, n: Option<u64>) {
    match n {
        Some(n) => b.set_value(n),
        None => b.set_unknown(()),
    }
}
pub fn result(mut b: wire::generation_result::Builder<'_>, r: &ResultData) {
    b.set_model(&r.model);
    b.set_finish_reason(r.reason);
    b.set_error(&r.error);
    let mut blocks = b.reborrow().init_content(r.content.len() as u32);
    for (i, c) in r.content.iter().enumerate() {
        content(blocks.reborrow().get(i as u32), c);
    }
    let mut u = b.init_usage();
    count(u.reborrow().init_input_tokens(), r.usage.input);
    count(u.reborrow().init_output_tokens(), r.usage.output);
    count(u.reborrow().init_cache_read_tokens(), r.usage.cache_read);
    count(u.init_cache_write_tokens(), r.usage.cache_write);
}
pub fn event(mut b: wire::generation_event::Builder<'_>, e: &Event) {
    match e {
        Event::Start(i, c) => {
            b.set_index(*i);
            content(b.init_start(), c);
        }
        Event::Delta(i, s) => {
            b.set_index(*i);
            b.set_delta(s);
        }
        Event::End(i) => {
            b.set_index(*i);
            b.set_end(());
        }
    }
}
pub fn profile(mut b: wire::profile::Builder<'_>) {
    b.set_text(true);
    b.set_images(true);
    b.set_tools(true);
    b.set_streaming(true);
}
