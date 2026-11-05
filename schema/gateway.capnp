@0xdba1c073e922b876;
using Conversation = import "conversation.capnp";
using Grain = import "/grain.capnp";
# Persistence is a gateway implementation detail, not part of the shared API.
interface PersistentProvider extends(Conversation.ConversationProvider, Grain.AppPersistent(Text)) {}
