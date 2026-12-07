# LLM Gateway

LLM Gateway lets Sandstorm apps use language models through a shared conversation API. Configure a provider in a gateway grain, then grant another app access through the Powerbox. The gateway connects to the model provider through an Outbound HTTP connector grain.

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

On upstream Sandstorm, install the [Outbound HTTP shim](https://github.com/mnutt/outbound-http-shim) and have an administrator grant its connector grain TCP network access. Create an LLM Gateway grain, choose **Connect Provider** in settings, and select the connector in the Powerbox. To build a distributable package, stop the dev session and enter the VM with `spktool vm ssh`. Run the following inside the VM with the app signing key available in the mounted keyring:

```sh
cd /opt/app
.sandstorm/build.sh
cd .sandstorm
spk pack --keyring=/host-dot-sandstorm/sandstorm-keyring \
  --pkg-def=sandstorm-pkgdef.capnp:pkgdef ../dist/llm-gateway.spk
spk verify --details ../dist/llm-gateway.spk
```

## License

[Apache License 2.0](LICENSE).
