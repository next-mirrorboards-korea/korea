# korea

Biblioteki usług Rust w workspace mirrorboards.

- `korea`: koperta konfiguracji (`Envelope`: pola ze zmiennych środowiska `RODZAJ_POLE`),
  start serwera (`korea::server`: gRPC, gRPC-Web i Connect z jednej obsługi, sonda zdrowia,
  zamykanie w krokach) i transport Fetch dla klientów `wasm32` (`korea::fetch`).
- `korea-macros`: `#[derive(Envelope)]`.
- `korea-build`: `build.rs` dla crate'ów z kodem z proto. Buduje graf z `buf.yaml` w korzeniu
  workspace'u przypiętym `buf` (skrypt `toolkit/toolkit-proto/proto-toolchain/tool`, FW-231)
  i generuje kod `connectrpc` dla wskazanych plików.

## Koperta serwera

| Zmienna | Domyślnie | Znaczenie |
| --- | --- | --- |
| `KOREA_SERVER_LISTEN` | `127.0.0.1:8080` | adres nasłuchu |
| `KOREA_SERVER_LOG` | `info` | filtr dziennika (`tracing_subscriber::EnvFilter`) |
| `KOREA_SERVER_SHUTDOWN_NOTICE` | `1s` | czas od `NOT_SERVING` do początku zamykania |
| `KOREA_SERVER_SHUTDOWN_GRACE` | `10s` | najdłuższe czekanie na trwające wywołania |
| `KOREA_SERVER_HTTP2_KEEPALIVE` | `20s` | odstęp pingów HTTP/2 |

Czasy mają jednostkę `ms`, `s` albo `m`. Drugi SIGTERM albo SIGINT w trakcie zamykania kończy
proces od razu.

## Testy

Z korzenia workspace'u:

```sh
cargo test -p korea
cargo clippy -p korea -p korea-macros --target wasm32-unknown-unknown
```
