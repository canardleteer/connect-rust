fn main() {
    connectrpc_build::Config::new()
        .profile(connectrpc_build::Profile::Portable)
        .portable_unary_feature("unary")
        .portable_json_feature("json")
        .generate_json(true)
        .includes(&["proto"])
        .files(&["proto/echo.proto"])
        .include_file("proto.rs")
        .compile()
        .expect("generate the portable loopback service");
}
