//! Unarna odpowiedź Connect typowanej usługi ma dokładny `Content-Length` (strażnik aury odmawia
//! jej bez niego, FW-294), a strumień go nie ma. Serwer nie zna żadnej kompresji.

#![cfg(not(target_arch = "wasm32"))]

use std::time::Duration;

use bytes::Bytes;
use connectrpc::Router;
use connectrpc::client::{ClientTransport, HttpClient, full_body};
use http_body_util::BodyExt;
use korea::envelope::{Envelope, Variables};
use korea::server::{Server, ServerEnvelope};

const PATIENCE: Duration = Duration::from_secs(10);

#[tokio::test(flavor = "multi_thread")]
async fn a_unary_answer_has_its_exact_length_and_a_stream_none() {
    let envelope = ServerEnvelope::read(&Variables::from_pairs([
        ("KOREA_SERVER_LISTEN", "127.0.0.1:0"),
        ("KOREA_SERVER_SHUTDOWN_NOTICE", "100ms"),
    ]))
    .unwrap();
    let server = Server::bind(&envelope).await.unwrap();
    let uri = format!("http://{}", server.local_addr());
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let served = tokio::spawn(
        server.serve(Router::new(), &["aura.test.v1.Test"], async move {
            let _ = stopped.await;
        }),
    );
    let client = HttpClient::plaintext();

    // Check znanej usługi (proto), Check nieznanej (błąd Connect jako JSON) i Check w JSON.
    // HealthCheckRequest { service: "aura.test.v1.Test" }: pole 1, długość 17.
    let mut known = vec![0x0a, 17];
    known.extend_from_slice(b"aura.test.v1.Test");
    for (content_type, body, status) in [
        ("application/proto", Bytes::from(known), 200),
        (
            "application/proto",
            Bytes::from_static(b"\x0a\x07unknown"),
            404,
        ),
        ("application/json", Bytes::from_static(b"{}"), 200),
    ] {
        let request = http::Request::post(format!("{uri}/grpc.health.v1.Health/Check"))
            .header(http::header::CONTENT_TYPE, content_type)
            .header("connect-protocol-version", "1")
            .body(full_body(body))
            .unwrap();
        let response = tokio::time::timeout(PATIENCE, client.send(request))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response.status().as_u16(), status, "{content_type}");
        let length = response
            .headers()
            .get(http::header::CONTENT_LENGTH)
            .unwrap_or_else(|| panic!("{content_type} {status}: no Content-Length"))
            .to_str()
            .unwrap()
            .parse::<usize>()
            .unwrap();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        assert!(!body.is_empty(), "{content_type} {status}");
        assert_eq!(length, body.len(), "{content_type} {status}");
    }

    // Poprawnie spakowane gzipem żądanie Check: serwer z pustym rejestrem go nie przyjmuje.
    const GZIPPED_CHECK: [u8; 37] = [
        0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xff, 0xe3, 0x12, 0x4c, 0x2c, 0x2d,
        0x4a, 0xd4, 0x2b, 0x49, 0x2d, 0x2e, 0xd1, 0x2b, 0x33, 0xd4, 0x0b, 0x01, 0xd2, 0x00, 0x02,
        0x7a, 0x64, 0xfc, 0x13, 0x00, 0x00, 0x00,
    ];
    let request = http::Request::post(format!("{uri}/grpc.health.v1.Health/Check"))
        .header(http::header::CONTENT_TYPE, "application/proto")
        .header(http::header::CONTENT_ENCODING, "gzip")
        .header("connect-protocol-version", "1")
        .body(full_body(Bytes::from_static(&GZIPPED_CHECK)))
        .unwrap();
    let response = tokio::time::timeout(PATIENCE, client.send(request))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response.status().as_u16(), 501);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let body = String::from_utf8_lossy(&body);
    assert!(body.contains("unimplemented"), "{body}");

    // Watch to strumień Connect: koperta z pustym żądaniem; pierwsza wiadomość przychodzi od
    // razu, a strumień trwa, więc test patrzy tylko na nagłówki.
    let request = http::Request::post(format!("{uri}/grpc.health.v1.Health/Watch"))
        .header(http::header::CONTENT_TYPE, "application/connect+proto")
        .header("connect-protocol-version", "1")
        .body(full_body(Bytes::from_static(&[0, 0, 0, 0, 0])))
        .unwrap();
    let response = tokio::time::timeout(PATIENCE, client.send(request))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response.status().as_u16(), 200);
    assert!(
        !response
            .headers()
            .contains_key(http::header::CONTENT_LENGTH),
        "a stream has a Content-Length"
    );
    drop(response);

    drop(stop);
    tokio::time::timeout(PATIENCE, served)
        .await
        .expect("the server stops in time")
        .unwrap()
        .expect("the server stops without an error");
}
