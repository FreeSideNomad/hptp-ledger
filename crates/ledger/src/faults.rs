//! Test-only fault points: a named place in the code that a test can make panic or pause, for
//! one key (a `txn_id`, a `batch_id`). [`hit`] is an empty `async fn` unless the `test-hooks`
//! feature is on, and only `[dev-dependencies]` turn it on, so a release build has no points.
use uuid::Uuid;

/// A fault point: panics or waits if a test armed `point` for `key`; otherwise nothing.
pub async fn hit(key: Uuid, point: &'static str) {
    #[cfg(feature = "test-hooks")]
    armed::hit(key, point).await;
    #[cfg(not(feature = "test-hooks"))]
    let _ = (key, point);
}

#[cfg(feature = "test-hooks")]
pub use armed::{Paused, panic_at, pause_at};

#[cfg(feature = "test-hooks")]
mod armed {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::{Arc, Mutex, OnceLock};
    use tokio::sync::{Notify, watch};
    use uuid::Uuid;

    enum Action {
        Panic { left: u32 },
        Pause(Arc<Pause>),
    }

    struct Pause {
        arrived: AtomicU32,
        arrival: Notify,
        go: watch::Sender<bool>,
    }

    type Table = Mutex<HashMap<(Uuid, &'static str), Action>>;

    fn table() -> &'static Table {
        static T: OnceLock<Table> = OnceLock::new();
        T.get_or_init(Table::default)
    }

    /// The next `times` hits of `point` for `key` panic.
    pub fn panic_at(key: Uuid, point: &'static str, times: u32) {
        assert!(times > 0);
        table()
            .lock()
            .unwrap()
            .insert((key, point), Action::Panic { left: times });
    }

    /// Every hit of `point` for `key` waits until [`Paused::release`].
    pub fn pause_at(key: Uuid, point: &'static str) -> Paused {
        let pause = Arc::new(Pause {
            arrived: AtomicU32::new(0),
            arrival: Notify::new(),
            go: watch::channel(false).0,
        });
        table()
            .lock()
            .unwrap()
            .insert((key, point), Action::Pause(pause.clone()));
        Paused { key, point, pause }
    }

    /// An armed pause.
    pub struct Paused {
        key: Uuid,
        point: &'static str,
        pause: Arc<Pause>,
    }

    impl Paused {
        /// Wait until `n` hits are waiting at the point.
        pub async fn reached(&self, n: u32) {
            loop {
                let notified = self.pause.arrival.notified();
                if self.pause.arrived.load(Ordering::SeqCst) >= n {
                    return;
                }
                notified.await;
            }
        }

        /// Let every waiting hit go on, and disarm the point.
        pub fn release(self) {
            table().lock().unwrap().remove(&(self.key, self.point));
            let _ = self.pause.go.send(true);
        }
    }

    pub(super) async fn hit(key: Uuid, point: &'static str) {
        let pause = {
            let mut t = table().lock().unwrap();
            match t.get_mut(&(key, point)) {
                None => return,
                Some(Action::Pause(p)) => p.clone(),
                Some(Action::Panic { left }) => {
                    *left -= 1;
                    if *left == 0 {
                        t.remove(&(key, point));
                    }
                    drop(t);
                    panic!("fault point {point} for {key}");
                }
            }
        };
        let mut go = pause.go.subscribe();
        pause.arrived.fetch_add(1, Ordering::SeqCst);
        pause.arrival.notify_waiters();
        while !*go.borrow_and_update() {
            if go.changed().await.is_err() {
                return;
            }
        }
    }
}
