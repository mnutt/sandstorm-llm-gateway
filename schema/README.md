# Conversation capability

`conversation.capnp` is the provider-neutral public contract. It replaces the
former OpenAI-compatible HTTP Powerbox API; there is no compatibility endpoint.
`gateway.capnp` adds Sandstorm persistence only for this gateway's implementation.
The other schemas in this directory are older transport snapshots; the Rust
transport uses the schemas in `vendor/sandstorm`.

## Connecting a consumer

Request the `ConversationProvider` interface ID `0xbd5a94357d46e6aa` through
Powerbox. The tag value is a `ConversationProvider` feature `Profile` (the
`Profile` type is declared at file scope); set the booleans your client requires:

```capnp
using Conversation = import "conversation.capnp";
const profile :Conversation.Profile = (text = true, tools = true, streaming = true);
# PowerboxDescriptor: (tags = [(id = 0xbd5a94357d46e6aa, value = .profile)])
```

Select this grain and click **Use this provider**. The same button in a normal
session offers the capability to another app. Sandstorm requires the exporting
session's `invoke` permission and revokes access if that permission is lost.
Consumers redeem the Powerbox claim token, then save the capability through
`SandstormApi.save()` and restore it through `SandstormApi.restore()` as usual.
They cast the restored capability to `ConversationProvider`, not `ApiSession`.
The capability follows this gateway's configuration; it does not freeze the
upstream model or connection at the time it is granted.

`describe()` reports the configured model list, default, and adapter features.
Feature support is not a guarantee that every configured upstream model supports
images or tools. The settings UI can fetch available model IDs through the saved
provider connection. Saving the default and allowlist determines which IDs
`describe()` returns.

## Generating

1. Supply explicit conversation history, optional instructions and client tool
   definitions, and a positive output token limit (default 4096). Empty model
   selects the gateway default. A configured model list is enforced.
2. Call `generate(request, events)` and retain the returned `Generation` handle.
   Omit `events` for buffered use; it follows the same upstream streaming path.
3. For streaming, acknowledge each `emit` call before waiting for another.
   Indices are contiguous in start order; blocks can interleave. Append deltas
   to text/refusal strings or tool argument JSON. A tool's final arguments must
   be a JSON object. Continuation blocks arrive whole without deltas.
4. Call `finish()` for the final content, finish reason, and usage. It is
   repeatable. With an event sink, normal completion waits for acknowledgment of
   the final complete event. Never wait for `finish()` inside an event callback.
5. For tool calls, execute tools under the consumer's own authority, append the
   returned assistant content followed by matching user tool results, then
   generate again. This capability grants no authority to execute tools.

`cancel()` interrupts upstream work, including a stalled event acknowledgment.
It is idempotent. Cancellation may omit the final stream event; `finish()`
resolves with `cancelled`. Dropping the last generation reference (including
outstanding calls) also cancels work. Generation handles are ephemeral and
cannot survive grain restarts; provider capabilities can.

Input images are inline PNG/JPEG/GIF/WebP bytes, not arbitrary fetch URLs.
Provider reasoning state is returned as opaque continuation blocks. Preserve
these unchanged and in order when replaying an assistant turn. They are bound
to the normalized provider URL and requested model/alias; changing either rejects
reuse. Thinking controls, hosted tools, and structured-output guarantees are not
part of this baseline. `requiredFeatures` rejects unknown requirements explicitly.

`inputTokens` includes cache reads and writes; cache counters are subsets. Unknown
counts are represented explicitly rather than as zero. Anthropic's cumulative
output usage updates replace prior values. A truncated stream fails and leaves
final output usage unknown. Provider failure, refusal, output limit, tool handoff,
and normal completion are distinct outcomes. Unknown provider stop reasons stay
`unknown`, never successful completion.

## Implemented adapters

* OpenAI Responses: `/responses`, stateless input, encrypted reasoning
  continuation, function calls/results, text/refusal streaming and usage.
* Anthropic Messages: `/messages`, top-level instructions, content blocks,
  tool calls/results, signed thinking continuation, cache-aware usage. The
  adapter currently pins `anthropic-version: 2023-06-01` and uses a workspace-scoped
  API key with Sandstorm's managed bearer authentication.

Set the base URL to `https://api.anthropic.com/v1` for Anthropic; other URLs use
the Responses adapter. Set an appropriate default model and reconnect after
changing destinations. Credentials remain in Sandstorm. The browser test panel
uses the same neutral adapter. Anthropic costs remain unavailable rather than
using OpenAI prices.

The Outgoing HTTP capability supplies transport only. The adapters own provider
SSE parsing, finish semantics and usage. The implementation bounds SSE events and
retained output to 8 MiB, caps output blocks at 4096, and acknowledges one native
event at a time. Consumers must tolerate a generation failing at these limits.

AppHooks on a long-lived bridge connection implement capability restoration.
`bridgeConfig.expectAppHooks` and the `viewInfo.matchRequests` descriptor are
required. The existing HTTP bridge continues serving the browser UI.

## Local Ollama

Ollama 0.13.3 or later exposes a stateless `/v1/responses` endpoint, so it uses
our existing Responses adapter without another Cap'n Proto interface or a native
NDJSON parser. Choose an installed model that supports the requested features;
tool calling, images and thinking depend on the model.

In provider settings:

1. Set the base URL to `http://<ollama-host>:11434/v1/`.
2. Select **None (local Ollama)** for authentication.
3. Set the default model and model allowlist to installed Ollama model names.
4. Save settings, then **Connect Provider** to authorize Outgoing HTTP access.

The host must be reachable from the Sandstorm server, including its VM if used.
`localhost` refers to that server, not the browser or necessarily the machine
running the development tools. Sandstorm's outbound driver applies its network
address filters; private/loopback addresses can be blocked by the administrator's
IP blacklist. This app does not bypass those filters. The server administrator
must provide an approved route to the Ollama service.

No dummy API key is needed. The Powerbox request advertises only the selected
authentication method; changing it invalidates the current connection. Pending
grants are rejected if the URL or authentication settings change while connecting.
Local no-auth access is separate from Ollama's authenticated cloud service.

Requests send the complete supplied history and `store: false`, with no
`previous_response_id`. Reasoning continuation items are retained verbatim and
bound to the provider and requested model. A field named `encrypted_content`
must not be assumed to contain encrypted data on compatible servers. Clients
should treat all continuations as opaque provider data.

The synthetic Ollama conformance fixture covers reasoning, function-call argument
events, completion usage and a tool-result follow-up. It is not a live Ollama
integration test. Finish reasons and token counts can only be as precise as the
compatible endpoint reports; model-specific behavior still needs live validation.

References: [Ollama OpenAI compatibility](https://docs.ollama.com/api/openai-compatibility),
[authentication](https://docs.ollama.com/api/authentication), and
[Responses implementation](https://github.com/ollama/ollama/blob/main/openai/responses.go).

## Validation and reference material

`cargo test` exercises request mapping, native capability save/restore, typed
streaming over a mocked Outgoing HTTP capability, cancellation, missing usage,
continuations, fragmented UTF-8/SSE and malformed/truncated output. The browser
checks run with `node --test tests/app.test.cjs`. These are local tests, not live
provider or full Sandstorm UI integration tests.

### Opt-in live Ollama check

`conversation::tests::live_ollama_through_sandstorm` is ignored by default. Build
it with `cargo test --no-run` in the development VM, then run the resulting test
executable **inside a configured development grain**:

```sh
/var/live-ollama-test live_ollama_through_sandstorm --ignored --nocapture
```

Use `spktool enter-grain` (or the equivalent namespace entry), and copy the guest
built test executable into the grain's `/var` first. The test requires the real
`/tmp/sandstorm-api` socket and the grain's saved provider configuration. Connect
a no-auth Ollama grant through the UI and choose a tool-capable model. The test
uses that grant, generates text, calls `get_weather`, supplies a synthetic weather
result, replays history, and cancels a generation after a native delta arrives.
It verifies the gateway's cancellation result, not provider compute reclamation.
It makes real model requests and adds entries to the grain's request log.

Validated with Ollama 0.40.14 and `qwen3:0.6b` through Sandstorm's Outgoing HTTP
driver. Text streaming, tool-result replay, and cancellation passed. Loopback was
temporarily permitted in this dedicated test server's IP blacklist and the
original restriction was restored afterward. The test does not validate a
separate consumer grain's Powerbox save/restore path.

This run exposed two transport requirements now covered by automated tests:
ignore exceptions from the optional `ByteStream.expectSize()` hint, and close the
response channel on `done()` even if the peer retains the stream capability.

Development VM notes: this machine required switching its Lima instance to 9p
mounts after repeated KVM failures with VirtioFS. The custom Sandstorm build uses
a low version number, so set `UPDATE_CHANNEL=none` in that development server's
configuration to prevent an automatic replacement by an incompatible public build.

* [OpenAI streaming events](https://developers.openai.com/api/reference/resources/responses/streaming-events)
* [OpenAI function calling](https://developers.openai.com/api/docs/guides/function-calling)
* [Anthropic Messages](https://platform.claude.com/docs/en/api/messages/create)
* [Anthropic streaming](https://platform.claude.com/docs/en/build-with-claude/streaming)
* [Anthropic authentication and headers](https://platform.claude.com/docs/en/api/overview)
