For an example usage, see https://github.com/dwrensha/sandstorm-rawapi-example-rust
Local schema update: this is sandstorm-rust 0.25.0 with api-session.capnp and
web-session.capnp from the api-session-powerbox-auth Sandstorm worktree. It adds
401/429, distinct server-error statuses, and API operational-header metadata.
Regenerate through build.rs; keep the schema files aligned with Sandstorm when
updating the dependency. The remaining crate source is unchanged.
