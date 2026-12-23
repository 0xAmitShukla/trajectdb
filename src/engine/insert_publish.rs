//! Group commit for the catalog publishes that acknowledge stateless custom-table inserts.

use std::sync::{Condvar, Mutex, PoisonError};

use crate::error::{DbError, Result};

/// Catalog publishes that acknowledge stateless custom-table inserts. They run one at a time.
/// An insert is covered by the first publish that starts after its rows are written. When a
/// publish is already running, the insert waits for it to finish; then one waiting insert runs
/// the next publish for every insert waiting by then, so concurrent inserts share one upload.
/// Each insert receives the outcome of the publish that covered it.
#[derive(Default)]
pub(super) struct StatelessInsertPublishes {
    state: Mutex<PublishState>,
    finished: Condvar,
}

#[derive(Default)]
struct PublishState {
    /// Publishes started so far. Publish `n` is the `n`-th to start, counting from 1.
    started: u64,
    /// Publishes finished so far. One runs at a time, so this is `started` or `started - 1`.
    finished: u64,
    /// The number of the last publish that published a bundle.
    last_published: u64,
    /// Why the last publish that did not publish a bundle failed.
    last_failure: String,
    /// Inserts waiting for a publish to finish.
    #[cfg(test)]
    waiting: usize,
}

fn poisoned<T>(e: PoisonError<T>) -> DbError {
    DbError::LockPoisoned(e.to_string())
}

impl StatelessInsertPublishes {
    /// Return once a publish that started after this call has published a bundle. When no
    /// publish is running, this thread runs `publish`, which returns whether it published a
    /// bundle. The error of a publish this thread ran is returned as is; any other failure is
    /// returned as a storage error that starts with `failed`.
    pub(super) fn publish_after_write(
        &self,
        failed: &str,
        publish: impl FnOnce() -> Result<bool>,
    ) -> Result<()> {
        let mut state = self.state.lock().map_err(poisoned)?;
        let covering = state.started + 1;
        loop {
            if state.finished >= covering {
                return if state.last_published >= covering {
                    Ok(())
                } else {
                    Err(DbError::Storage(format!("{failed}: {}", state.last_failure)))
                };
            }
            if state.started == state.finished {
                // No publish is running, and none has started since this call: run the next one,
                // which is `covering`, for this insert and every insert waiting for it.
                state.started += 1;
                let turn = Turn {
                    publishes: self,
                    number: state.started,
                    published: false,
                    failure: "the publish stopped before it finished".to_string(),
                };
                drop(state);
                return turn.run(failed, publish);
            }
            #[cfg(test)]
            {
                state.waiting += 1;
            }
            state = self.finished.wait(state).map_err(poisoned)?;
            #[cfg(test)]
            {
                state.waiting -= 1;
            }
        }
    }
}

/// The publish this thread runs. Dropping it records the outcome and wakes every waiting
/// insert, also when the publish panics.
struct Turn<'a> {
    publishes: &'a StatelessInsertPublishes,
    number: u64,
    published: bool,
    failure: String,
}

impl Turn<'_> {
    fn run(mut self, failed: &str, publish: impl FnOnce() -> Result<bool>) -> Result<()> {
        let result = match publish() {
            Ok(true) => Ok(()),
            Ok(false) => Err(DbError::Storage(format!(
                "{failed}: the upload kept the previous bundle"
            ))),
            Err(e) => Err(e),
        };
        match &result {
            Ok(()) => self.published = true,
            Err(e) => self.failure = e.to_string(),
        }
        result
    }
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        let mut state = self
            .publishes
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        state.finished = self.number;
        if self.published {
            state.last_published = self.number;
        } else {
            state.last_failure = std::mem::take(&mut self.failure);
        }
        drop(state);
        self.publishes.finished.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    const WAIT: Duration = Duration::from_secs(30);
    const FAILED: &str = "the catalog bundle was not published";

    /// Starts a publish on another thread that blocks until `release` is sent, and returns
    /// once it is running.
    fn start_blocked_publish(
        publishes: &Arc<StatelessInsertPublishes>,
    ) -> (mpsc::Sender<()>, std::thread::JoinHandle<Result<()>>) {
        let (entered_tx, entered) = mpsc::channel();
        let (release, release_rx) = mpsc::channel::<()>();
        let first = Arc::clone(publishes);
        let handle = std::thread::spawn(move || {
            first.publish_after_write(FAILED, || {
                entered_tx.send(()).unwrap();
                release_rx.recv_timeout(WAIT).unwrap();
                Ok(true)
            })
        });
        entered.recv_timeout(WAIT).expect("the first publish started");
        (release, handle)
    }

    fn wait_for_waiters(publishes: &StatelessInsertPublishes, n: usize) {
        let deadline = Instant::now() + WAIT;
        while publishes.state.lock().unwrap().waiting < n {
            assert!(Instant::now() < deadline, "{n} inserts never waited");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    // Two inserts written while a publish runs are not covered by it, since its snapshot may
    // predate their rows. They share the next publish instead of running one each.
    #[test]
    fn inserts_written_during_a_publish_share_the_next_one() {
        let publishes = Arc::new(StatelessInsertPublishes::default());
        let (release, first) = start_blocked_publish(&publishes);
        let runs = Arc::new(AtomicUsize::new(0));
        let waiters: Vec<_> = (0..2)
            .map(|_| {
                let publishes = Arc::clone(&publishes);
                let runs = Arc::clone(&runs);
                std::thread::spawn(move || {
                    publishes.publish_after_write(FAILED, || {
                        runs.fetch_add(1, Ordering::SeqCst);
                        Ok(true)
                    })
                })
            })
            .collect();
        wait_for_waiters(&publishes, 2);
        assert_eq!(runs.load(Ordering::SeqCst), 0, "no insert ran a publish while one ran");
        release.send(()).unwrap();
        first.join().unwrap().expect("the first publish");
        for waiter in waiters {
            waiter.join().unwrap().expect("covered by the second publish");
        }
        assert_eq!(runs.load(Ordering::SeqCst), 1, "one publish covered both inserts");
        let state = publishes.state.lock().unwrap();
        assert_eq!((state.started, state.finished, state.last_published), (2, 2, 2));
    }

    // A failed publish fails every insert it covered. The insert that ran it gets its error;
    // the others get a storage error that carries it.
    #[test]
    fn a_failed_publish_fails_every_insert_it_covered() {
        let publishes = Arc::new(StatelessInsertPublishes::default());
        let (release, first) = start_blocked_publish(&publishes);
        let waiters: Vec<_> = (0..2)
            .map(|_| {
                let publishes = Arc::clone(&publishes);
                std::thread::spawn(move || {
                    publishes.publish_after_write(FAILED, || {
                        Err(DbError::Storage("bucket unavailable".into()))
                    })
                })
            })
            .collect();
        wait_for_waiters(&publishes, 2);
        release.send(()).unwrap();
        first.join().unwrap().expect("the first publish covered only its own insert");
        for waiter in waiters {
            let err = waiter
                .join()
                .unwrap()
                .expect_err("rows that no published bundle holds are not acknowledged");
            assert!(err.to_string().contains("bucket unavailable"), "{err}");
        }
        // The next insert is covered by a new publish, not by the failed one.
        publishes
            .publish_after_write(FAILED, || Ok(true))
            .expect("a later publish");
    }

    // An upload that kept the previous bundle is a failure, and a publish that panics fails
    // the inserts waiting for it instead of leaving them waiting.
    #[test]
    fn a_kept_bundle_or_a_panicked_publish_is_not_an_acknowledgement() {
        let publishes = Arc::new(StatelessInsertPublishes::default());
        let err = publishes
            .publish_after_write(FAILED, || Ok(false))
            .expect_err("the upload kept the previous bundle");
        assert!(err.to_string().contains(FAILED), "{err}");

        let (release, first) = start_blocked_publish(&publishes);
        let waiters: Vec<_> = (0..2)
            .map(|_| {
                let publishes = Arc::clone(&publishes);
                std::thread::spawn(move || {
                    publishes.publish_after_write(FAILED, || panic!("publish panicked"))
                })
            })
            .collect();
        wait_for_waiters(&publishes, 2);
        release.send(()).unwrap();
        first.join().unwrap().expect("the first publish");
        let outcomes: Vec<_> = waiters.into_iter().map(|w| w.join()).collect();
        assert_eq!(
            outcomes.iter().filter(|o| o.is_err()).count(),
            1,
            "one waiting insert ran the second publish and panicked"
        );
        for outcome in outcomes.into_iter().flatten() {
            let err = outcome.expect_err("the other insert was not acknowledged");
            assert!(err.to_string().contains("stopped before it finished"), "{err}");
        }
    }
}
