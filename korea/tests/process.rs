//! Proces serwera, którego dziennika nie da się zapisać: usługa odpowiada dalej i kończy się zwykłym
//! kodem. Tylko Linux: tylko on ma urządzenie `/dev/full`.

#![cfg(target_os = "linux")]

use std::fs::File;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::num::NonZeroU32;
use std::os::fd::OwnedFd;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::Duration;

use bytes::Bytes;
use connectrpc::client::{ClientTransport, Http2Connection, full_body};
use http_body_util::BodyExt;
use korea::server::{Limits, run_http};
use rustix::net::{AddressFamily, SocketFlags, SocketType, sockopt};
use rustix::process::{Pid, Signal};

/// Zmienna procesu usługi; bez niej to zwykły przebieg testów.
const PROCESS: &str = "KOREA_TEST_PROCESS";

/// Najdłuższe czekanie na odpowiedź albo koniec procesu: kończy tylko test, który zawisł.
const PATIENCE: Duration = Duration::from_secs(30);

/// Odpowiedź usługi.
const ANSWER: &str = "answered";

const LIMITS: Limits = Limits {
    connections: 4,
    wait: Duration::from_millis(200),
    streams: NonZeroU32::new(8).unwrap(),
    stream_window: 16 * 1024,
    connection_window: 128 * 1024,
    header_list: 8 * 1024,
    socket_buffer: 64 * 1024,
    preface: PATIENCE,
    idle: Duration::from_secs(60),
};

/// Proces usługi, która każde wywołanie wpisuje do dziennika: uruchamia go [`Service::start`] z tej
/// samej binarki. Zwykły przebieg testów go pomija.
#[test]
fn a_process_of_the_test() {
    if std::env::var_os(PROCESS).is_none() {
        return;
    }
    let service = axum::routing::any(|| async {
        tracing::info!("called");
        ANSWER
    });
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(run_http(|_| service, LIMITS))
        .unwrap();
}

/// Działający proces usługi; ginie razem z wartością.
struct Service {
    process: Child,
    address: SocketAddr,
    /// Trzyma port usługi od wyboru do końca testu.
    _port: OwnedFd,
}

impl Service {
    /// Usługa z dziennikiem w `stderr`. Test go nie przeczyta, więc adres wybiera sam.
    fn start(stderr: Stdio) -> Self {
        let (port, address) = reserved();
        let process = Command::new(std::env::current_exe().unwrap())
            // Bez `--nocapture` `eprintln!` pisałoby do bufora testu, a nie na standardowy błąd.
            .args(["--exact", "a_process_of_the_test", "--nocapture"])
            .env(PROCESS, "1")
            .env("KOREA_SERVER_LISTEN", address.to_string())
            .env("KOREA_SERVER_LOG", "info")
            .env("KOREA_SERVER_SHUTDOWN_NOTICE", "100ms")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(stderr)
            .spawn()
            .unwrap();
        Self {
            process,
            address,
            _port: port,
        }
    }

    /// Połączenie z usługą, gdy zacznie słuchać.
    async fn connect(&mut self) -> Http2Connection {
        let uri: http::Uri = format!("http://{}", self.address).parse().unwrap();
        let connected = async {
            loop {
                if let Some(status) = self.process.try_wait().unwrap() {
                    panic!("the service ended before it answered: {status}");
                }
                match Http2Connection::connect_plaintext(uri.clone()).await {
                    Ok(connection) => return connection,
                    Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
                }
            }
        };
        tokio::time::timeout(PATIENCE, connected)
            .await
            .expect("the service listens in time")
    }

    /// Stan procesu po SIGTERM.
    async fn end(&mut self) -> ExitStatus {
        let pid = Pid::from_raw(self.process.id().try_into().unwrap()).unwrap();
        rustix::process::kill_process(pid, Signal::TERM).unwrap();
        let ended = async {
            loop {
                if let Some(status) = self.process.try_wait().unwrap() {
                    return status;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::time::timeout(PATIENCE, ended)
            .await
            .expect("the service ends in time")
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

/// Wolny adres i gniazdo, które go trzyma. Gniazdo nie słucha i ma `SO_REUSEADDR`, więc usługa zwiąże
/// ten sam adres, a system nie da go nikomu, kto prosi o dowolny port.
fn reserved() -> (OwnedFd, SocketAddr) {
    let socket = rustix::net::socket_with(
        AddressFamily::INET,
        SocketType::STREAM,
        SocketFlags::CLOEXEC,
        None,
    )
    .unwrap();
    sockopt::set_socket_reuseaddr(&socket, true).unwrap();
    rustix::net::bind(&socket, &SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)).unwrap();
    let address = rustix::net::getsockname(&socket).unwrap();
    (socket, address.try_into().unwrap())
}

/// Usługa z dziennikiem w `stderr` odpowiada na wywołanie i kończy się po SIGTERM kodem 0.
async fn serves_and_ends(stderr: Stdio) {
    let mut service = Service::start(stderr);
    let connection = service.connect().await.shared(1);
    let request = http::Request::post(format!("http://{}/", service.address))
        .body(full_body(Bytes::new()))
        .unwrap();
    let response = tokio::time::timeout(PATIENCE, connection.send(request))
        .await
        .expect("the service answers in time")
        .unwrap();
    assert_eq!(response.status(), http::StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(body, ANSWER.as_bytes());

    let status = service.end().await;
    assert_eq!(status.code(), Some(0), "{status}");
}

/// Każdy zapis na `/dev/full` kończy się błędem braku miejsca.
#[tokio::test]
async fn a_service_whose_log_is_full_serves_and_ends() {
    let full = File::options().write(true).open("/dev/full").unwrap();
    serves_and_ends(full.into()).await;
}

/// Zapis do potoku, którego nikt już nie czyta, kończy się błędem.
#[tokio::test]
async fn a_service_whose_log_has_no_reader_serves_and_ends() {
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    serves_and_ends(writer.into()).await;
}
