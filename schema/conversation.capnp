@0xa029b4158d5a4096;

# Display text for this interface in Powerbox descriptors and capability grants.
const providerTitle :Text = "Conversation provider";
const providerVerbPhrase :Text = "can generate model responses";
const providerDescription :Text = "Lists the gateway’s configured models and generates responses through its connected provider. Requests can include images and tool definitions, and responses can stream as they arrive. Requests may incur charges on the connected provider account.";

# Provider-neutral, stateless conversation protocol. The interface ID is the
# Powerbox tag ID; its value is Profile. Unknown requested features MUST fail.
interface ConversationProvider @0xbd5a94357d46e6aa {
  describe @0 () -> (info :ProviderInfo);
  generate @1 (request :GenerateRequest, events :GenerationEvents)
      -> (generation :Generation);
  # events may be null for buffered callers. Both modes run the same generation.
  # Invalid requests fail before generation is returned, without upstream work.
}

struct Profile {
  # All true fields are requirements in a query and guarantees in an offer.
  text @0 :Bool;
  images @1 :Bool;
  tools @2 :Bool;
  streaming @3 :Bool;
}
struct ProviderInfo {
  models @0 :List(Text);
  defaultModel @1 :Text;
  features @2 :Profile;
  # Features describe the adapter; a particular model may reject a feature.
}
struct GenerateRequest {
  model @0 :Text; # Empty selects the configured default.
  instructions @1 :Text;
  messages @2 :List(Message);
  tools @3 :List(Tool);
  maxOutputTokens @4 :UInt32 = 4096; # Must be positive; includes reasoning tokens.
  requiredFeatures @5 :List(Text);
  # This revision accepts only text, images, tools, streaming. Other features
  # (including structured output, hosted tools, and reasoning controls) fail.
}
struct Message {
  role @0 :Role;
  content @1 :List(Content);
  enum Role { user @0; assistant @1; }
}
struct Content {
  union {
    text @0 :Text;
    image @1 :Image;
    toolCall @2 :ToolCall;
    toolResult @3 :ToolResult;
    refusal @4 :Text; # Output only.
    continuation @5 :Continuation;
  }
}
struct Continuation {
  # Opaque reasoning state. Return unchanged in the same assistant turn and
  # order. Valid only for the originating provider URL and model. Not text.
  provider @0 :Text;
  model @1 :Text; # Requested model/alias, not a resolved snapshot name.
  data @2 :Data;
}
struct Image {
  mediaType @0 :Text; # image/png, image/jpeg, image/gif, image/webp
  data @1 :Data; # Inline only: never grants URL fetching authority.
}
struct Tool {
  name @0 :Text;
  description @1 :Text;
  inputSchema @2 :Text; # JSON object schema; no strict-output guarantee.
}
struct ToolCall {
  id @0 :Text;
  name @1 :Text;
  arguments @2 :Text; # JSON object; empty at block start, deltas form JSON.
}
struct ToolResult {
  callId @0 :Text;
  text @1 :Text;
}
interface Generation {
  cancel @0 ();
  finish @1 () -> (result :GenerationResult);
  # Repeatable. Resolves after all acknowledged events, including completion.
  # Dropping the last Generation capability cancels unfinished upstream work.
}
interface GenerationEvents {
  emit @0 (event :GenerationEvent);
  # Ordered, one call in flight. Return to acknowledge and allow more output.
  # Rejection/disconnection cancels upstream work; do not await finish here.
}
struct GenerationEvent {
  index @0 :UInt32;
  union {
    start @1 :Content; # New contiguous index. Text/refusal/arguments empty.
    delta @2 :Text; # Append text, refusal text, or tool argument JSON fragment.
    end @3 :Void;
    complete @4 :GenerationResult;
  }
  # Each block has start, zero or more deltas, end. Blocks may interleave.
  # Complete occurs once on normal termination and may terminate open blocks
  # on failure. Cancellation/disconnection may omit complete; finish resolves
  # cancelled even if the consumer stops acknowledging events.
  # Continuation blocks arrive whole at start and have no deltas.
}
struct OptionalCount {
  union { unknown @0 :Void; value @1 :UInt64; }
}
struct Usage {
  inputTokens @0 :OptionalCount; # Total input including cache reads/writes.
  outputTokens @1 :OptionalCount;
  cacheReadTokens @2 :OptionalCount; # Subset of inputTokens.
  cacheWriteTokens @3 :OptionalCount; # Subset of inputTokens.
}
struct GenerationResult {
  model @0 :Text;
  content @1 :List(Content);
  finishReason @2 :FinishReason;
  usage @3 :Usage;
  error @4 :Text; # Diagnostic for failure; not a structured retry contract.
  enum FinishReason {
    unknown @0; complete @1; toolCalls @2; outputLimit @3;
    refusal @4; cancelled @5; failed @6;
  }
}
