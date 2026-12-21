//! Serwer z jednym serwisem HTTP (`Server::serve_http`): serwis dostaje każde żądanie poza
//! sondą zdrowia, sonda działa jak przy typowanych usługach, a zamknięcie jest łagodne.

#![cfg(not(target_arch = "wasm32"))]

use std::convert::Infallible;
use std::future::Ready;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use connectrpc::Protocol;
use connectrpc::client::{ClientConfig, ClientTransport, HttpClient, full_body};
use connectrpc_health::wire::{HealthCheckRequest, ServingStatus};
use http_body_util::BodyExt;
use korea::envelope::{Envelope, Variables};
use korea::server::{Server, ServerEnvelope};

/// Serwis, który odpowiada metodą, ścieżką i ciałem żądania.
#[derive(Clone)]
struct Mirror;

impl<B> tower_service::Service<http::Request<B>> for Mirror
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
{
    type Response = http::Response<String>;
    type Error = Infallible;
    type Future = Ready<Result<Self::Response, Infallible>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        let line = format!("{} {}", request.method(), request.uri().path());
        std::future::ready(Ok(http::Response::new(line)))
    }
}

const PATIENCE: Duration = Duration::from_secs(10);

#[tokio::test(flavor = "multi_thread")]
async fn a_http_service_gets_every_request_but_the_health_probe() {
    let envelope = ServerEnvelope::read(&Variables::from_pairs([
        ("KOREA_SERVER_LISTEN", "127.0.0.1:0"),
        ("KOREA_SERVER_SHUTDOWN_NOTICE", "100ms"),
    ]))
    .unwrap();
    let server = Server::bind(&envelope).await.unwrap();
    let uri: http::Uri = format!("http://{}", server.local_addr()).parse().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let served = tokio::spawn(
        server.serve_http(Mirror, &["aura.test.v1.Test"], async move {
            let _ = stopped.await;
        }),
    );

    let client = HttpClient::plaintext();
    for path in [
        "/xboards.echo.v1.Echo/Say",
        "/",
        "/grpc.health.v1.Health/Other",
    ] {
        let request = http::Request::post(format!("{uri}{}", &path[1..]))
            .body(full_body(Bytes::from_static(b"body")))
            .unwrap();
        let response = tokio::time::timeout(PATIENCE, client.send(request))
            .await
            .unwrap()
            .unwrap();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(body, format!("POST {path}").as_bytes(), "{path}");
    }

    let connection = connectrpc::client::Http2Connection::connect_plaintext(uri.clone())
        .await
        .unwrap()
        .shared(4);
    let grpc = connectrpc_health::HealthClient::new(
        connection,
        ClientConfig::new(uri.clone()).with_protocol(Protocol::Grpc),
    );
    let connect = connectrpc_health::HealthClient::new(
        HttpClient::plaintext(),
        ClientConfig::new(uri.clone()).with_protocol(Protocol::Connect),
    );
    for service in ["", "aura.test.v1.Test"] {
        let request = || HealthCheckRequest {
            service: service.to_owned(),
        };
        let statuses = [
            tokio::time::timeout(PATIENCE, grpc.check(request())).await,
            tokio::time::timeout(PATIENCE, connect.check(request())).await,
        ];
        for status in statuses {
            let status = status.unwrap().unwrap().into_owned().status;
            assert_eq!(
                status.to_i32(),
                ServingStatus::SERVING as i32,
                "{service:?}"
            );
        }
    }

    drop(stop);
    tokio::time::timeout(PATIENCE, served)
        .await
        .expect("the server stops in time")
        .unwrap()
        .expect("the server stops without an error");
}

/// Serwer na gnieździe, które związał ktoś inny (nadzorca w komórce): obsługuje na nim, a koperta
/// musi mówić o tym samym adresie.
#[tokio::test(flavor = "multi_thread")]
async fn a_server_serves_on_a_listener_bound_by_another() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();

    let other = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let elsewhere = ServerEnvelope::read(&Variables::from_pairs([(
        "KOREA_SERVER_LISTEN",
        other.local_addr().unwrap().to_string().as_str(),
    )]))
    .unwrap();
    let refused = Server::on(listener.try_clone().unwrap(), &elsewhere).unwrap_err();
    assert!(
        refused
            .to_string()
            .contains("not on the address of the envelope"),
        "{refused}"
    );

    let envelope = ServerEnvelope::read(&Variables::from_pairs([
        ("KOREA_SERVER_LISTEN", address.to_string().as_str()),
        ("KOREA_SERVER_SHUTDOWN_NOTICE", "100ms"),
    ]))
    .unwrap();
    let server = Server::on(listener, &envelope).unwrap();
    assert_eq!(server.local_addr(), address);
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let served = tokio::spawn(
        server.serve_http(Mirror, &["aura.test.v1.Test"], async move {
            let _ = stopped.await;
        }),
    );

    let request = http::Request::post(format!("http://{address}/xboards.echo.v1.Echo/Say"))
        .body(full_body(Bytes::from_static(b"body")))
        .unwrap();
    let response = tokio::time::timeout(PATIENCE, HttpClient::plaintext().send(request))
        .await
        .unwrap()
        .unwrap();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(body, "POST /xboards.echo.v1.Echo/Say".as_bytes());

    drop(stop);
    tokio::time::timeout(PATIENCE, served)
        .await
        .expect("the server stops in time")
        .unwrap()
        .expect("the server stops without an error");
}

/// Sonda serwera z gotowością (strażnik): `NOT_SERVING` przed gotowością i po jej utracie,
/// `SERVING` w gotowości, a od zamykania `NOT_SERVING` bez względu na gotowość (N5 przeglądu S3).
#[tokio::test(flavor = "multi_thread")]
async fn the_probe_of_a_server_follows_its_readiness_until_it_stops() {
    let envelope = ServerEnvelope::read(&Variables::from_pairs([
        ("KOREA_SERVER_LISTEN", "127.0.0.1:0"),
        // Sprawdzenia po początku zamykania mieszczą się w czasie ogłoszenia, zanim serwer
        // przestanie przyjmować połączenia.
        ("KOREA_SERVER_SHUTDOWN_NOTICE", "5s"),
    ]))
    .unwrap();
    let (ready, readiness) = tokio::sync::watch::channel(false);
    let server = Server::bind(&envelope).await.unwrap().ready_when(readiness);
    let uri: http::Uri = format!("http://{}", server.local_addr()).parse().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let served = tokio::spawn(
        server.serve_http(Mirror, &["aura.test.v1.Test"], async move {
            let _ = stopped.await;
        }),
    );
    let client = connectrpc_health::HealthClient::new(
        HttpClient::plaintext(),
        ClientConfig::new(uri).with_protocol(Protocol::Connect),
    );
    let check = |service: &'static str| {
        let client = &client;
        async move {
            tokio::time::timeout(
                PATIENCE,
                client.check(HealthCheckRequest {
                    service: service.to_owned(),
                }),
            )
            .await
            .unwrap()
            .unwrap()
            .into_owned()
            .status
            .to_i32()
        }
    };
    let (serving, not_serving) = (
        ServingStatus::SERVING as i32,
        ServingStatus::NOT_SERVING as i32,
    );
    // Zmiana gotowości dociera do sondy przez zadanie w tle: czekamy na nią, nie na czas.
    let until = |service: &'static str, want: i32| {
        let check = &check;
        async move {
            tokio::time::timeout(PATIENCE, async {
                while check(service).await != want {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("the probe follows the readiness in time");
        }
    };
    for service in ["", "aura.test.v1.Test"] {
        assert_eq!(check(service).await, not_serving, "{service:?}");
    }
    ready.send_replace(true);
    until("", serving).await;
    until("aura.test.v1.Test", serving).await;
    ready.send_replace(false);
    until("", not_serving).await;
    ready.send_replace(true);
    until("", serving).await;

    drop(stop);
    until("", not_serving).await;
    // Od zamykania serwer już nie słucha gotowości: zwolnił jej odbiornik, więc żadna zmiana nie
    // wróci do sondy (L2 przeglądu kodu S4).
    tokio::time::timeout(PATIENCE, ready.closed())
        .await
        .expect("the server lets go of the readiness when it stops");
    ready.send_replace(true);
    for service in ["", "aura.test.v1.Test"] {
        assert_eq!(check(service).await, not_serving, "{service:?}");
    }
    tokio::time::timeout(PATIENCE, served)
        .await
        .expect("the server stops in time")
        .unwrap()
        .expect("the server stops without an error");
}
