//! Miejsca na połączenia portu, do którego łączą się obcy ([`Limits::connections`]).
//!
//! Ile połączeń otworzy brama przed serwerem, zależy od jej wątków, a nie od liczby wywołań. Dlatego
//! połączenie ponad granicę nie odpada od razu: serwer łagodnie zamyka najdłużej bezczynne, a nowe
//! czeka na jego miejsce. Gdy wszystkie mają wywołania w toku, pierwsze, które je skończy, oddaje
//! miejsce. Wywołania w toku i te, które klient wysłał, zanim przeczytał `GOAWAY`, dobiegają końca.
//!
//! [`Limits::connections`]: super::Limits::connections

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use axum::body::{Body, HttpBody};
use axum::response::Response;
use bytes::Bytes;
use http_body::{Frame, SizeHint};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;
use tower_service::Service;

/// Najwięcej połączeń, które naraz czekają na miejsce; dalsze serwer zamyka od razu.
pub const MOST_WAITING: usize = 64;

/// Tyle ma zamykane połączenie na oddanie miejsca, zanim serwer zacznie robić je gdzie indziej.
const LEAVE: Duration = Duration::from_secs(1);

/// Tyle zamykane połączenie może jeszcze trwać bez wywołań: klient odbiera w tym czasie resztę
/// ostatniej odpowiedzi.
const LINGER: Duration = Duration::from_secs(5);

/// Tyle najdłużej trwa, zanim bezczynne połączenie odda miejsce następnemu, także gdy jego klient nie
/// kończy zamykania. Kto czeka dłużej ([`Limits::wait`]), nie przegrywa z takim klientem. Połączenie, które
/// nie skończyło jeszcze żadnego wywołania, jest bezczynne dopiero po [`Limits::preface`].
///
/// [`Limits::wait`]: super::Limits::wait
/// [`Limits::preface`]: super::Limits::preface
pub const HANDOVER: Duration = Duration::from_secs(LEAVE.as_secs() + LINGER.as_secs());

/// Miejsca jednego portu.
pub struct Places {
    free: Arc<Semaphore>,
    wait: Duration,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    seats: BTreeMap<u64, Seat>,
    /// Kolejny numer: miejsca albo chwili, w której połączenie zostało bez wywołań.
    next: u64,
    waiting: usize,
}

/// Połączenie, które ma miejsce.
struct Seat {
    calls: usize,
    /// Od kiedy jest bez wywołań; `None`, dopóki nie skończyło pierwszego: świeże połączenie właśnie
    /// ma je przynieść, a zamknięte przed nim zgubiłoby je. Bez żadnego wywołania ma swój termin
    /// ([`Place::unused`]).
    idle: Option<u64>,
    closing: bool,
    /// Zamykane, ale nie oddało miejsca na czas ([`Place::linger`]).
    late: bool,
    close: CancellationToken,
}

impl State {
    fn number(&mut self) -> u64 {
        self.next += 1;
        self.next
    }

    /// Zamyka tyle najdłużej bezczynnych połączeń, ile czeka na miejsce. Zamykane, które ma znowu
    /// wywołanie w toku albo się ociąga, miejsca prędko nie odda, więc się nie liczy.
    fn make_room(&mut self) {
        let leaving = |seat: &&Seat| seat.closing && !seat.late && seat.calls == 0;
        let mut closing = self.seats.values().filter(leaving).count();
        while closing < self.waiting {
            let free = |seat: &&mut Seat| !seat.closing && seat.calls == 0 && seat.idle.is_some();
            let Some(seat) = self
                .seats
                .values_mut()
                .filter(free)
                .min_by_key(|seat| seat.idle)
            else {
                return;
            };
            seat.closing = true;
            seat.close.cancel();
            closing += 1;
        }
    }
}

impl Places {
    /// `most` miejsc; na wolne połączenie czeka najwyżej `wait`.
    pub fn new(most: usize, wait: Duration) -> Arc<Self> {
        Arc::new(Self {
            free: Arc::new(Semaphore::new(most)),
            wait,
            state: Mutex::default(),
        })
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .expect("the lock of the places is not poisoned")
    }

    /// Wolne miejsce, jeśli jest.
    pub fn free(self: &Arc<Self>) -> Option<Place> {
        let permit = Arc::clone(&self.free).try_acquire_owned().ok()?;
        Some(self.seat(permit))
    }

    /// Kolejka do miejsca; `None`, gdy czeka już [`MOST_WAITING`] połączeń.
    pub fn queue(self: &Arc<Self>) -> Option<Waiting> {
        let mut state = self.state();
        if state.waiting == MOST_WAITING {
            return None;
        }
        state.waiting += 1;
        state.make_room();
        drop(state);
        Some(Waiting(Arc::clone(self)))
    }

    fn seat(self: &Arc<Self>, permit: OwnedSemaphorePermit) -> Place {
        let close = CancellationToken::new();
        let mut state = self.state();
        let id = state.number();
        let seat = Seat {
            calls: 0,
            idle: None,
            closing: false,
            late: false,
            close: close.clone(),
        };
        state.seats.insert(id, seat);
        drop(state);
        Place {
            id,
            close,
            places: Arc::clone(self),
            _permit: permit,
        }
    }
}

/// Połączenie w kolejce; porzucone z niej wychodzi.
pub struct Waiting(Arc<Places>);

impl Waiting {
    /// Miejsce, gdy zwolni się na czas.
    pub async fn place(self) -> Option<Place> {
        let free = Arc::clone(&self.0.free).acquire_owned();
        let permit = tokio::time::timeout(self.0.wait, free).await.ok()?.ok()?;
        Some(self.0.seat(permit))
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        self.0.state().waiting -= 1;
    }
}

/// Miejsce jednego połączenia; porzucone wraca do puli.
pub struct Place {
    id: u64,
    close: CancellationToken,
    places: Arc<Places>,
    _permit: OwnedSemaphorePermit,
}

impl Place {
    /// Połączenie nie przyniosło żadnego wywołania na czas, więc odtąd liczy się jak bezczynne.
    pub fn unused(&self) {
        self.change(|seat, now| {
            seat.idle.get_or_insert(now);
        });
    }

    /// Spełnia się, gdy połączenie ma oddać miejsce.
    pub fn closing(&self) -> CancellationToken {
        self.close.clone()
    }

    /// Spełnia się, gdy połączenie ma oddać miejsce, a mimo to trzyma je przez [`LINGER`] bez żadnego
    /// wywołania: jego klient nie kończy zamykania, więc serwer zrywa je sam.
    pub async fn linger(&self) {
        self.close.cancelled().await;
        tokio::time::sleep(LEAVE).await;
        self.change(|seat, _| seat.late = true);
        loop {
            let idle = self.idle();
            tokio::time::sleep(LINGER).await;
            if idle.is_some() && idle == self.idle() {
                return;
            }
        }
    }

    /// Od kiedy połączenie jest bez wywołań; `None`, gdy jakieś ma.
    fn idle(&self) -> Option<u64> {
        let state = self.places.state();
        let seat = state.seats.get(&self.id)?;
        if seat.calls == 0 { seat.idle } else { None }
    }

    fn change(&self, change: impl FnOnce(&mut Seat, u64)) {
        let mut state = self.places.state();
        let now = state.number();
        if let Some(seat) = state.seats.get_mut(&self.id) {
            change(seat, now);
        }
        state.make_room();
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        self.places.state().seats.remove(&self.id);
    }
}

/// Jedno wywołanie w toku na połączeniu.
struct Call(Arc<Place>);

impl Call {
    fn on(place: &Arc<Place>) -> Self {
        place.change(|seat, _| seat.calls += 1);
        Self(Arc::clone(place))
    }
}

impl Drop for Call {
    fn drop(&mut self) {
        self.0.change(|seat, now| {
            seat.calls -= 1;
            seat.idle = Some(now);
        });
    }
}

/// Serwis jednego połączenia, który liczy jego wywołania w toku: od żądania do końca ciała odpowiedzi.
#[derive(Clone)]
pub struct Counted {
    pub app: axum::Router,
    pub place: Arc<Place>,
}

impl<B> Service<http::Request<B>> for Counted
where
    B: HttpBody<Data = Bytes> + Send + 'static,
    B::Error: Into<axum::BoxError>,
{
    type Response = http::Response<Answer>;
    type Error = Infallible;
    type Future = Answering<<axum::Router as Service<http::Request<B>>>::Future>;

    fn poll_ready(&mut self, context: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Service::<http::Request<B>>::poll_ready(&mut self.app, context)
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        let call = Call::on(&self.place);
        Answering {
            answer: Box::pin(self.app.call(request)),
            call: Some(call),
        }
    }
}

/// Odpowiedź, na którą czeka wywołanie.
pub struct Answering<F> {
    answer: Pin<Box<F>>,
    call: Option<Call>,
}

impl<F: Future<Output = Result<Response, Infallible>>> Future for Answering<F> {
    type Output = Result<http::Response<Answer>, Infallible>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let Ok(answer) = ready!(self.answer.as_mut().poll(context));
        let call = self.call.take();
        Poll::Ready(Ok(answer.map(|body| Answer { body, _call: call })))
    }
}

/// Ciało odpowiedzi, które do końca trzyma swoje wywołanie.
pub struct Answer {
    body: Body,
    _call: Option<Call>,
}

impl HttpBody for Answer {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        Pin::new(&mut self.body).poll_frame(context)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use axum::body::Body;
    use tower_service::Service as _;

    use super::{Call, Counted, HANDOVER, LEAVE, LINGER, Place, Places};

    const WAIT: Duration = Duration::from_secs(5);

    /// Dwa czekające połączenia zamykają dwa bezczynne, a nie dwa razy to samo.
    #[tokio::test]
    async fn every_waiting_connection_gets_the_place_of_another_idle_one() {
        let places = Places::new(3, WAIT);
        let held: Vec<_> = (0..3).map(|_| places.free().unwrap()).collect();
        assert!(places.free().is_none());
        held.iter().for_each(|place| place.unused());

        let waiting = [places.queue().unwrap(), places.queue().unwrap()];
        let closing: Vec<_> = held.iter().map(|place| place.closing()).collect();
        let closed = |index: usize| closing[index].is_cancelled();
        assert_eq!((closed(0), closed(1), closed(2)), (true, true, false));
        drop(held);
        for waiting in waiting {
            assert!(waiting.place().await.is_some());
        }
        assert!(places.free().is_some());
    }

    /// Miejsce przechodzi dalej dowolnie wiele razy: zamknięte połączenie znika ze spisu.
    #[tokio::test]
    async fn a_place_goes_from_one_connection_to_the_next() {
        let places = Places::new(1, WAIT);
        let mut place = places.free().unwrap();
        for _ in 0..5 {
            place.unused();
            assert!(!place.closing().is_cancelled(), "nobody waits");
            let waiting = places.queue().unwrap();
            assert!(place.closing().is_cancelled());
            drop(place);
            place = waiting.place().await.unwrap();
        }
    }

    /// Połączenie, którego odpowiedź jeszcze idzie, nie jest bezczynne, choć poprzednie wywołanie
    /// skończyło dawniej niż inne; miejsce oddaje dopiero z końcem odpowiedzi.
    #[tokio::test]
    async fn a_connection_with_an_answer_on_its_way_keeps_its_place() {
        async fn answer(place: &Arc<Place>) -> http::Response<super::Answer> {
            let mut service = Counted {
                app: axum::Router::new().fallback(|| async { "answer" }),
                place: Arc::clone(place),
            };
            let Ok(answer) = service.call(http::Request::new(Body::empty())).await;
            answer
        }

        let places = Places::new(2, WAIT);
        let [busy, idle] = [(), ()].map(|()| Arc::new(places.free().unwrap()));
        drop(answer(&busy).await);
        drop(answer(&idle).await);
        let going = answer(&busy).await;

        let _first = places.queue().unwrap();
        assert!(idle.closing().is_cancelled());
        let _second = places.queue().unwrap();
        assert!(!busy.closing().is_cancelled());
        drop(going);
        assert!(busy.closing().is_cancelled());
    }

    /// Zamykane połączenie, które ma znowu wywołanie, nie zatrzymuje robienia miejsca gdzie indziej.
    #[tokio::test]
    async fn a_call_on_a_closing_connection_does_not_hold_the_others_back() {
        let places = Places::new(2, WAIT);
        let [first, second] = [(), ()].map(|()| Arc::new(places.free().unwrap()));
        first.unused();
        second.unused();
        let _waiting = places.queue().unwrap();
        assert!(first.closing().is_cancelled());
        assert!(!second.closing().is_cancelled());

        let _call = Call::on(&first);
        assert!(second.closing().is_cancelled());
    }

    /// Tak samo zamykane połączenie, którego klient się ociąga: po [`LEAVE`] miejsce robi inne, a ono
    /// samo ma [`LINGER`] bez wywołań do końca. Wywołanie zaczyna ten czas od nowa.
    #[tokio::test(start_paused = true)]
    async fn a_connection_that_does_not_leave_holds_nobody_back_and_ends() {
        let places = Places::new(2, WAIT);
        let [first, second] = [(), ()].map(|()| Arc::new(places.free().unwrap()));
        first.unused();
        second.unused();
        let _waiting = places.queue().unwrap();
        let lingers = tokio::spawn({
            let first = Arc::clone(&first);
            async move { first.linger().await }
        });
        let short = Duration::from_millis(100);
        tokio::time::sleep(LEAVE - short).await;
        assert!(!second.closing().is_cancelled());
        tokio::time::sleep(2 * short).await;
        assert!(second.closing().is_cancelled());

        let call = Call::on(&first);
        tokio::time::sleep(3 * LINGER).await;
        assert!(!lingers.is_finished(), "a call is in flight");
        drop(call);
        tokio::time::sleep(LINGER - short).await;
        assert!(
            !lingers.is_finished(),
            "the rest of the answer may be on its way"
        );
        tokio::time::sleep(LINGER + 2 * short).await;
        assert!(lingers.is_finished());
    }

    /// Bezczynne połączenie, którego klient milczy, oddaje miejsce po [`HANDOVER`], nie wcześniej i nie
    /// później.
    #[tokio::test(start_paused = true)]
    async fn a_silent_connection_hands_its_place_over_in_time() {
        let places = Places::new(1, 2 * HANDOVER);
        let place = places.free().unwrap();
        place.unused();
        let waiting = places.queue().unwrap();
        let began = tokio::time::Instant::now();
        let silent = async move { place.linger().await };
        let (next, ()) = tokio::join!(waiting.place(), silent);
        assert!(next.is_some());
        let more = began.elapsed().checked_sub(HANDOVER);
        assert!(more.is_some_and(|more| more < Duration::from_millis(10)));
    }
}
