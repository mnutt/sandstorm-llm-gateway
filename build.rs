fn main() {
    println!("cargo:rerun-if-changed=schema/outbound-http-session.capnp");
    println!("cargo:rerun-if-changed=schema/util.capnp");

    capnpc::CompilerCommand::new()
        .src_prefix("schema")
        .file("schema/outbound-http-session.capnp")
        .run()
        .expect("compiling outbound HTTP schema");
}
