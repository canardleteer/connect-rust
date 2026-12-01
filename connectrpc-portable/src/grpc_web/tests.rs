use crate::{Header, Limits, grpc_web};

#[test]
fn protobuf_only_runtime_rejects_binary_json_media_before_dispatch() {
    let limits = Limits::default();
    let fields = [Header::new("content-type", b"application/grpc-web+json")];
    let prepared = grpc_web::Request::prepare("POST", "/fixture.Echo/Call", &fields, &limits);
    let Err(rejection) = prepared else {
        panic!("a Protobuf-only build accepted JSON media");
    };
    assert_eq!(rejection.http_status, 415);
}
