# korea

Biblioteki usług Rust w workspace mirrorboards.

- `korea`: koperta konfiguracji (`Envelope`: pola ze zmiennych środowiska `RODZAJ_POLE`;
  `Envelope::unknown` podaje zmienne z przedrostkiem koperty, które nie są jej polami, a `Variables::pairs` wszystkie zmienne z wartościami bez przycinania), start serwera (`korea::server`), dzwoniący z nagłówków `Aura-Caller-*` (`korea::caller`)
  i transport Fetch dla klientów `wasm32` (`korea::fetch`).
- `korea-macros`: `#[derive(Envelope)]`.
- `korea-build`: `build.rs` dla crate'ów z kodem z proto. Generuje kod `connectrpc` z gotowego
  zbioru opisów crate'a w `descriptors/` (AF-Q278), bez buf, Go i sieci; zbiór pisze z jednego
  grafu buf workspace'u generator `toolkit/toolkit-proto/proto-toolchain/tool descriptors`
  (FW-231), a `korea_build::check` w teście crate'a łapie zbiór zapomniany po zmianie proto.

## Serwer

`korea::server::run` uruchamia proces z typowanymi usługami (`connectrpc::Router`): gRPC,
gRPC-Web i Connect z jednej obsługi. `korea::server::run_http` uruchamia proces z jednym
serwisem HTTP (`tower_service::Service`), który sam czyta żądania, np. strażnika. Oba mają tę samą
kopertę, dziennik, sygnały i zamykanie w krokach.

`run` składa obsługę w jeden router (axum tylko jako warstwa składania), ma sondę
`grpc.health.v1.Health` i podaje router pętli połączeń connectrpc (`connectrpc::axum::serve`).

`run_http` stoi na porcie, do którego łączą się obcy: serwis dostaje każde żądanie, sondy tam nie ma,
a serwer trzyma granice `korea::server::Limits`:

- liczba połączeń: dla nowego ponad nią serwer łagodnie zamyka najdłużej bezczynne, a gdy wszystkie
  mają wywołania w toku, nowe czeka, aż któreś je skończy; po terminie czekania, albo gdy czekają już
  64, serwer je zamyka,
- liczba strumieni i okna HTTP/2, lista nagłówków, bufory gniazda w jądrze,
- samo HTTP/2: inny początek niż wstęp HTTP/2 dostaje `505` i koniec, bez czytania reszty,
- termin wstępu i czas bezczynności, po którym połączenie się kończy.

O połączeniach zamkniętych przez granice mówi dziennik, najwyżej raz na 10 sekund dla obcych.
Połączenia przyjmuje własna pętla korei, a każde prowadzi `connectrpc::server::serve_connection`.

Unarna odpowiedź Connect ma dokładny `Content-Length`, inaczej strażnik odmawia (FW-294): bez
długości strażnik nie zna rozmiaru wiadomości, zanim ją przekaże. connectrpc trzyma ciało takiej
odpowiedzi w pamięci w całości, ale nie podaje jego długości, więc `run` (warstwa w
`Server::serve`) dopisuje ją do każdej unarnej odpowiedzi Connect (`application/proto`,
`application/json`). Strumienie i gRPC mają koperty z długością i zostają bez zmian. Usługa spoza
Korei musi spełniać to samo.

`Server::serve` nie zna żadnej kompresji (jawnie pusty `CompressionRegistry`, FW-294): spakowane
żądanie dostaje `unimplemented`, a odpowiedzi idą bez kompresji. Cechy kompresji connectrpc wracają
do grafu przez unifikację cech, więc lista cech o tym nie decyduje.

## Dzwoniący

Strażnik usuwa każdy nagłówek `Aura-*` od dzwoniącego i pisze pięć swoich (FW-184):
`Aura-Caller-Identity` (pełna nazwa, np. `mania/ala`), `Aura-Caller-Number` (numer tożsamości,
np. `42`), `Aura-Caller-Namespace` (przestrzeń, np. `mania`), `Aura-Caller-Delegation` (rodzaj
delegacji: `CLIENT`, gdy dzwoni urządzenie, `SERVICE`, gdy dzwoni działająca usługa)
i `Aura-Catalog-Version` (wersja wpisu katalogu, w której sprawdził wywołanie). Dopisuje też
`Aura-Guard-Token`: token, który zna tylko on i usługa za nim, więc nagłówki dzwoniącego od
kogoś, kto ominie strażnika, nie przejdą. `korea::caller::Caller` pisze je (`write`) i czyta
(`from_headers`, token w stałym czasie) ściśle: brak nagłówka, nagłówek dwa razy albo zła
postać to błąd, który nazywa nagłówek, nigdy jego wartość.

Token leży w pliku z koperty `korea_caller`, którą czytają i strażnik, i usługa:

| Zmienna | Znaczenie |
| --- | --- |
| `KOREA_CALLER_GUARD_TOKEN_FILE` | plik tokenu strażnika; bez wartości domyślnej |

Strażnik losuje token (32 bajty, w pliku 64 małe litery szesnastkowe bez końca linii) przy każdym
starcie i zapisuje go atomowo, tylko do odczytu (`GuardToken::write`). Usługa czyta plik przez
`GuardTokenFile`: przy pierwszym wywołaniu, a potem tylko wtedy, gdy podany token się nie
zgadza, a plik się zmienił. Tak przyjmuje token strażnika po jego restarcie bez własnego restartu.
Czyta tylko zwykły plik o długości tokenu, bez dowiązań symbolicznych, z jednego deskryptora.
Zanim strażnik zapisze plik, wywołanie dostaje nazwaną odmowę (`NoGuardToken`). Token nigdy nie
leży w zmiennej środowiska, bo tę dziedziczy każdy proces potomny i widać ją w `/proc`. `Debug`
tokenu go nie pokazuje.

## Koperta serwera

`Server::bind` wiąże adres z koperty. `Server::on` bierze gniazdo, które związał ktoś inny, np.
nadzorca procesu, który trzyma port przez restart dziecka. Gniazdo musi słuchać na adresie
koperty. Ani jedno, ani drugie nie ustawia dziennika ani sygnałów: to robią tylko `run`
i `run_http`.

| Zmienna | Domyślnie | Znaczenie |
| --- | --- | --- |
| `KOREA_SERVER_LISTEN` | `127.0.0.1:8080` | adres nasłuchu |
| `KOREA_SERVER_LOG` | `info` | filtr dziennika (`tracing_subscriber::EnvFilter`) |
| `KOREA_SERVER_SHUTDOWN_NOTICE` | `1s` | czas od `NOT_SERVING` do początku zamykania |
| `KOREA_SERVER_SHUTDOWN_GRACE` | `10s` | najdłuższe czekanie na trwające wywołania |
| `KOREA_SERVER_HTTP2_KEEPALIVE` | `20s` | odstęp pingów HTTP/2 |
| `KOREA_SERVER_MAX_STREAMS` | `128` | najwięcej równoczesnych strumieni HTTP/2 na połączenie |

Czasy mają jednostkę `ms`, `s` albo `m`. Drugi SIGTERM albo SIGINT w trakcie zamykania kończy
proces od razu.

## Testy

Z korzenia workspace'u:

```sh
cargo test -p korea
cargo clippy -p korea -p korea-macros --target wasm32-unknown-unknown
```
