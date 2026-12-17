//! Transport klienta na Fetch API, dla `wasm32-unknown-unknown` (przeglądarka, Node).
//!
//! Ciało żądania idzie w całości, bo przeglądarka nie strumieniuje ciał żądań. Ciało
//! odpowiedzi przychodzi strumieniem (`ReadableStream`), więc strumień od serwera, także bez
//! końca (`watch --follow`), oddaje wiadomości od razu, gdy przyjdą.
//!
//! Wzór: `examples/wasm-client` w connectrpc/connect-rust v0.10.0 (ab6d7f7), z ciałem
//! odpowiedzi czytanym strumieniem zamiast w całości.

use bytes::Bytes;
use connectrpc::client::{ClientBody, ClientTransport};
use futures::future::BoxFuture;
use futures::{StreamExt, TryStreamExt};
use http::{Request, Response};
use http_body::Frame;
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, StreamBody};
use send_wrapper::SendWrapper;
use wasm_bindgen::JsCast;
use wasm_bindgen_futures::JsFuture;

/// Ciało odpowiedzi czytane strumieniem z `ReadableStream`.
pub type FetchBody = UnsyncBoxBody<Bytes, FetchError>;

/// Transport na globalnej funkcji `fetch` (okno, worker albo Node).
#[derive(Debug, Clone, Copy, Default)]
pub struct FetchTransport;

impl ClientTransport for FetchTransport {
    type ResponseBody = FetchBody;
    type Error = FetchError;

    fn send(
        &self,
        request: Request<ClientBody>,
    ) -> BoxFuture<'static, Result<Response<Self::ResponseBody>, Self::Error>> {
        // Typy JS nie są Send; na wasm32 jest jeden wątek, więc SendWrapper jest bezpieczny.
        Box::pin(SendWrapper::new(fetch(request)))
    }
}

async fn fetch(request: Request<ClientBody>) -> Result<Response<FetchBody>, FetchError> {
    let (parts, body) = request.into_parts();
    let body = body
        .collect()
        .await
        .map_err(|error| FetchError(error.to_string()))?
        .to_bytes();

    let headers = web_sys::Headers::new()?;
    for (name, value) in &parts.headers {
        let value = value
            .to_str()
            .map_err(|error| FetchError(error.to_string()))?;
        headers.append(name.as_str(), value)?;
    }

    let init = web_sys::RequestInit::new();
    init.set_method(parts.method.as_str());
    init.set_headers(&headers);
    init.set_body(&js_sys::Uint8Array::from(body.as_ref()));
    let request = web_sys::Request::new_with_str_and_init(&parts.uri.to_string(), &init)?;

    // Globalne `fetch` działa w oknie, w workerze i w Node.
    let global = js_sys::global();
    let fetch: js_sys::Function = js_sys::Reflect::get(&global, &"fetch".into())?.dyn_into()?;
    let promise: js_sys::Promise = fetch
        .call1(&wasm_bindgen::JsValue::undefined(), &request)?
        .dyn_into()?;
    let response: web_sys::Response = JsFuture::from(promise).await?.dyn_into()?;

    let status = http::StatusCode::from_u16(response.status())
        .map_err(|error| FetchError(error.to_string()))?;
    let mut builder = Response::builder().status(status);
    if let Some(entries) = js_sys::try_iter(&response.headers())? {
        for entry in entries {
            let pair: js_sys::Array = entry?.into();
            let (Some(name), Some(value)) = (pair.get(0).as_string(), pair.get(1).as_string())
            else {
                continue;
            };
            // Fetch sam rozpakowuje ciało według Content-Encoding, ale zostawia ten nagłówek
            // i Content-Length; oba nie pasują już do ciała, więc ich nie przekazujemy.
            if name.eq_ignore_ascii_case(http::header::CONTENT_ENCODING.as_str())
                || name.eq_ignore_ascii_case(http::header::CONTENT_LENGTH.as_str())
            {
                continue;
            }
            builder = builder.header(name, value);
        }
    }

    let body = match response.body() {
        Some(stream) => streamed_body(stream),
        None => http_body_util::Empty::new()
            .map_err(|never| match never {})
            .boxed_unsync(),
    };
    builder
        .body(body)
        .map_err(|error| FetchError(error.to_string()))
}

/// Ciało z `ReadableStream`: każdy fragment `Uint8Array` to jedna ramka danych.
fn streamed_body(stream: web_sys::ReadableStream) -> FetchBody {
    let chunks = wasm_streams::ReadableStream::from_raw(stream.unchecked_into())
        .into_stream()
        .map_err(FetchError::from)
        .and_then(|chunk| async move {
            let chunk: js_sys::Uint8Array = chunk.dyn_into()?;
            Ok(Frame::data(Bytes::from(chunk.to_vec())))
        })
        .boxed_local();
    StreamBody::new(SendWrapper::new(chunks)).boxed_unsync()
}

/// Błąd transportu: wyjątek JS albo błąd HTTP, zapisany jako tekst, bo `JsValue` nie jest
/// `Send`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct FetchError(pub String);

impl From<wasm_bindgen::JsValue> for FetchError {
    fn from(value: wasm_bindgen::JsValue) -> Self {
        Self(value.as_string().unwrap_or_else(|| format!("{value:?}")))
    }
}
