The platform bindings are based on sandstorm-rust 0.25.0. The API session, web session, and Powerbox schemas match upstream Sandstorm commit `a97cf3ee19d3bf2761cd597583ca5d998de425d8`.

The additional `outbound-http-session.capnp` defines the application-level capability provided by the Outbound HTTP shim. A connector grain can supply this interface on upstream Sandstorm.
