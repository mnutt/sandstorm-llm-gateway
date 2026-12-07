# LLM Gateway

LLM Gateway lets Sandstorm apps use language models through a shared conversation API. Configure a provider in a gateway grain, then grant another app access through the Powerbox. The gateway connects to the upstream provider through Sandstorm’s Outgoing HTTP capability.

## Features

- Connect to OpenAI Responses, Anthropic Messages, or a compatible local Ollama endpoint.
- Choose a default model and restrict which models clients can use.
- Stream responses, send images, and request tool calls on models that support them.
- Test a conversation and inspect request usage from the grain.

For client integration, see the [ConversationProvider API guide](schema/README.md).

## Build and run

Install `spktool` and a supported VM provider, such as Lima. From the repository root, create the development VM and start the app:

```sh
spktool vm create
spktool dev
```

Open the development Sandstorm server, create an LLM Gateway grain, and select **Connect Provider** in settings. The server needs support for Outgoing HTTP and the Sandstorm HTTP bridge app hooks. To build a distributable package, stop the dev session and run:

```sh
spktool pack dist/llm-gateway.spk
```

## License

[Apache License 2.0](LICENSE).
