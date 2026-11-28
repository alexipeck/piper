// The `piper::channel` backend that wrapped the experimental native queue.
// Not part of the build; see the ledger entry of 2026-11-28.

#[cfg(feature = "channel-native")]
mod native;

#[cfg(feature = "channel-native")]
mod backend {
    use super::native::{Queue, RecvDeadline, TryRecv};
    use super::*;
    use std::time::Instant;

    struct Shared<T> {
        queue: Queue<T>,
        /// `Some` for a bounded channel. The bound is soft: producers that
        /// find room at the same moment may each add one item past it.
        capacity: Option<usize>,
    }

    pub struct Sender<T> {
        shared: Arc<Shared<T>>,
    }

    impl<T> Clone for Sender<T> {
        fn clone(&self) -> Self {
            self.shared.queue.add_sender();
            Self {
                shared: Arc::clone(&self.shared),
            }
        }
    }

    impl<T> Drop for Sender<T> {
        fn drop(&mut self) {
            self.shared.queue.drop_sender();
        }
    }

    impl<T> Sender<T> {
        #[inline]
        pub fn send(&self, value: T) -> Result<(), SendError> {
            if let Some(capacity) = self.shared.capacity {
                self.wait_for_room(capacity, None, Duration::from_micros(50))?;
            }
            self.shared.queue.send(value).map_err(|_| SendError)
        }

        pub fn is_closed(&self) -> bool {
            self.shared.queue.receivers_gone()
        }

        /// Sends `value`, blocking while a bounded channel is full, until it is
        /// sent or `cancel` becomes true (checked at least every `poll`).
        pub fn send_cancellable(
            &self,
            value: T,
            cancel: &AtomicBool,
            poll: Duration,
        ) -> Result<(), SendError> {
            if let Some(capacity) = self.shared.capacity {
                self.wait_for_room(capacity, Some(cancel), poll)?;
            }
            self.shared.queue.send(value).map_err(|_| SendError)
        }

        fn wait_for_room(
            &self,
            capacity: usize,
            cancel: Option<&AtomicBool>,
            poll: Duration,
        ) -> Result<(), SendError> {
            let mut spins = 0u32;
            while self.shared.queue.len() >= capacity {
                if self.shared.queue.receivers_gone()
                    || cancel.is_some_and(|cancel| cancel.load(Ordering::Acquire))
                {
                    return Err(SendError);
                }
                spins = spins.saturating_add(1);
                if spins < 64 {
                    std::hint::spin_loop();
                } else if spins < 128 {
                    std::thread::yield_now();
                } else {
                    std::thread::sleep(poll.min(Duration::from_micros(50)));
                }
            }
            Ok(())
        }
    }

    pub struct Receiver<T> {
        shared: Arc<Shared<T>>,
    }

    impl<T> Clone for Receiver<T> {
        fn clone(&self) -> Self {
            self.shared.queue.add_receiver();
            Self {
                shared: Arc::clone(&self.shared),
            }
        }
    }

    impl<T> Drop for Receiver<T> {
        fn drop(&mut self) {
            self.shared.queue.drop_receiver();
        }
    }

    impl<T> Receiver<T> {
        #[inline]
        pub fn recv(&self) -> Result<T, RecvError> {
            self.shared.queue.recv(None).map_err(|_| RecvError)
        }

        #[inline]
        pub fn try_recv(&self) -> Result<T, TryRecvError> {
            self.shared.queue.try_recv().map_err(|error| match error {
                TryRecv::Empty => TryRecvError::Empty,
                TryRecv::Closed => TryRecvError::Closed,
            })
        }

        pub fn recv_timeout(&self, duration: Duration) -> Result<T, RecvTimeoutError> {
            // An item that is already queued costs no clock read.
            match self.shared.queue.try_recv() {
                Ok(value) => return Ok(value),
                Err(TryRecv::Closed) => return Err(RecvTimeoutError::Closed),
                Err(TryRecv::Empty) => {}
            }
            self.shared
                .queue
                .recv(Some(Instant::now() + duration))
                .map_err(|error| match error {
                    RecvDeadline::Timeout => RecvTimeoutError::Timeout,
                    RecvDeadline::Closed => RecvTimeoutError::Closed,
                })
        }

        pub fn len(&self) -> usize {
            self.shared.queue.len()
        }

        pub fn is_empty(&self) -> bool {
            self.shared.queue.is_empty()
        }

        pub fn is_terminated(&self) -> bool {
            self.shared.queue.senders_gone()
        }

        pub fn is_closed(&self) -> bool {
            self.shared.queue.senders_gone()
                && (self.shared.queue.receivers_gone() || self.shared.queue.is_empty())
        }
    }

    fn channel<T>(capacity: Option<usize>) -> (Sender<T>, Receiver<T>) {
        let shared = Arc::new(Shared {
            queue: Queue::new(),
            capacity,
        });
        (
            Sender {
                shared: Arc::clone(&shared),
            },
            Receiver { shared },
        )
    }

    pub fn bounded<T>(capacity: usize) -> (Sender<T>, Receiver<T>) {
        channel(Some(capacity.max(1)))
    }

    pub fn unbounded<T>() -> (Sender<T>, Receiver<T>) {
        channel(None)
    }
}

