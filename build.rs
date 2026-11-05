fn main() {
    println!("cargo:rerun-if-changed=schema/conversation.capnp");
    println!("cargo:rerun-if-changed=schema/gateway.capnp");
    capnpc::CompilerCommand::new()
        .src_prefix("schema")
        .import_path("vendor/sandstorm/schema")
        .crate_provides(
            "sandstorm",
            [
                0xc8d91463cfc4fb4a,
                0xecd50d792c3d9992,
                0xc822108a5c3d7d25,
                0xf6c200ab14cd53e4,
            ],
        )
        .file("schema/conversation.capnp")
        .file("schema/gateway.capnp")
        .run()
        .expect("compile conversation schema");
}
