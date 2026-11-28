// SPDX-License-Identifier: GPL-3.0-only
//! Server-owned bounded kernel-effect execution. No global executor or elastic
//! blocking pool. Async jobs are polled by their owning daemon, not detached.
pub use async_lock::SemaphoreGuardArc as OwnedSemaphorePermit;
pub use futures_channel::oneshot;
pub use futures_lite::future::{block_on, yield_now};
use futures_util::stream::{FuturesUnordered, StreamExt};
pub use server_test::test;
use std::{
    future::Future,
    io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

pub struct Semaphore(Arc<async_lock::Semaphore>);
impl Semaphore {
    pub fn new(n: usize) -> Self {
        Self(Arc::new(async_lock::Semaphore::new(n)))
    }
    pub async fn acquire_owned(self: Arc<Self>) -> io::Result<OwnedSemaphorePermit> {
        Ok(self.0.acquire_arc().await)
    }
    pub async fn acquire(&self) -> io::Result<async_lock::SemaphoreGuard<'_>> {
        Ok(self.0.acquire().await)
    }
    pub fn try_acquire_owned(self: Arc<Self>) -> io::Result<OwnedSemaphorePermit> {
        self.0
            .try_acquire_arc()
            .ok_or_else(|| io::Error::new(io::ErrorKind::WouldBlock, "effect admission exhausted"))
    }
}

type Work = Box<dyn FnOnce() + Send>;
/// Exactly `count` regular workers plus one reserved fatal-cleanup worker.
/// Admission permits are acquired before queueing. Pool closure never claims
/// that stalled kernel effects have settled. Worker originals outlive waiters.
pub struct Effects {
    regular: async_channel::Sender<Work>,
    cleanup: async_channel::Sender<Work>,
    permits: Arc<Semaphore>,
}
impl Effects {
    pub fn new(count: usize) -> io::Result<Self> {
        if count == 0 || count > 64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "effect worker bound",
            ));
        }
        let (regular, rx) = async_channel::bounded::<Work>(count);
        let (cleanup, crx) = async_channel::bounded::<Work>(1);
        for index in 0..=count {
            let receiver = if index == count {
                crx.clone()
            } else {
                rx.clone()
            };
            std::thread::Builder::new()
                .name(format!("device-effect-{index}"))
                .spawn(move || {
                    while let Ok(work) = receiver.recv_blocking() {
                        work();
                    }
                })?;
        }
        Ok(Self {
            regular,
            cleanup,
            permits: Arc::new(Semaphore::new(count)),
        })
    }
    pub async fn acquire_owned(self: Arc<Self>) -> io::Result<OwnedSemaphorePermit> {
        self.permits.clone().acquire_owned().await
    }
    pub fn try_acquire_owned(self: Arc<Self>) -> io::Result<OwnedSemaphorePermit> {
        self.permits.clone().try_acquire_owned()
    }
    pub async fn acquire(&self) -> io::Result<async_lock::SemaphoreGuard<'_>> {
        self.permits.acquire().await
    }
    pub fn submit<T: Send + 'static>(&self, work: impl FnOnce() -> T + Send + 'static) -> Job<T> {
        self.queue(&self.regular, work)
    }
    pub fn submit_cleanup<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> Job<T> {
        self.queue(&self.cleanup, work)
    }
    fn queue<T: Send + 'static>(
        &self,
        queue: &async_channel::Sender<Work>,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> Job<T> {
        let (tx, rx) = oneshot::channel();
        let task = Box::new(move || {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(work))
                .map_err(|_| io::Error::other("kernel-effect worker panicked"));
            let _ = tx.send(result);
        });
        if queue.try_send(task).is_err() { /* dropping sender delivers an actual error */ }
        Job(rx)
    }
}
pub struct Job<T>(oneshot::Receiver<io::Result<T>>);
impl<T> Future for Job<T> {
    type Output = io::Result<T>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0)
            .poll(cx)
            .map(|r| r.unwrap_or_else(|_| Err(io::Error::other("effect queue unavailable"))))
    }
}

pub struct Jobs<T>(FuturesUnordered<Pin<Box<dyn Future<Output = T> + Send>>>);
impl<T> Default for Jobs<T> {
    fn default() -> Self {
        Self::new()
    }
}
impl<T> Jobs<T> {
    pub fn new() -> Self {
        Self(FuturesUnordered::new())
    }
    pub fn spawn(&mut self, work: impl Future<Output = T> + Send + 'static) {
        self.0.push(Box::pin(work));
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    pub fn len(&self) -> usize {
        self.0.len()
    }
    pub async fn join_next(&mut self) -> Option<io::Result<T>> {
        self.0.next().await.map(Ok)
    }
}

pub mod mpsc {
    pub struct Sender<T>(async_channel::Sender<T>);
    pub struct Receiver<T>(async_channel::Receiver<T>);
    impl<T> Clone for Sender<T> {
        fn clone(&self) -> Self {
            Self(self.0.clone())
        }
    }
    pub fn channel<T>(n: usize) -> (Sender<T>, Receiver<T>) {
        let (s, r) = async_channel::bounded(n);
        (Sender(s), Receiver(r))
    }
    impl<T> Sender<T> {
        pub async fn send(&self, value: T) -> Result<(), async_channel::SendError<T>> {
            self.0.send(value).await
        }
        pub fn try_send(&self, value: T) -> Result<(), async_channel::TrySendError<T>> {
            self.0.try_send(value)
        }
    }
    impl<T> Receiver<T> {
        pub async fn recv(&self) -> Option<T> {
            self.0.recv().await.ok()
        }
        pub fn try_recv(&self) -> Result<T, async_channel::TryRecvError> {
            self.0.try_recv()
        }
    }
}
/// Boolean notification only; resources use their separate atomic admission gate.
pub mod watch {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    #[derive(Clone)]
    pub struct Sender {
        value: Arc<AtomicBool>,
        notify: async_channel::Sender<()>,
    }
    pub struct Receiver {
        value: Arc<AtomicBool>,
        notify: async_channel::Receiver<()>,
    }
    pub struct Value(bool);
    impl std::ops::Deref for Value {
        type Target = bool;
        fn deref(&self) -> &bool {
            &self.0
        }
    }
    pub fn channel(value: bool) -> (Sender, Receiver) {
        let value = Arc::new(AtomicBool::new(value));
        let (tx, rx) = async_channel::bounded(1);
        (
            Sender {
                value: value.clone(),
                notify: tx,
            },
            Receiver { value, notify: rx },
        )
    }
    impl Sender {
        pub fn send_replace(&self, value: bool) {
            self.value.store(value, Ordering::Release);
            let _ = self.notify.try_send(());
        }
    }
    impl Receiver {
        pub fn borrow(&self) -> Value {
            Value(self.value.load(Ordering::Acquire))
        }
        pub fn borrow_and_update(&mut self) -> Value {
            while self.notify.try_recv().is_ok() {}
            self.borrow()
        }
        pub async fn changed(&mut self) -> Result<(), async_channel::RecvError> {
            self.notify.recv().await
        }
    }
}

pub async fn timeout<T>(
    duration: std::time::Duration,
    work: impl Future<Output = T>,
) -> Result<T, io::Error> {
    futures_lite::future::or(async { Ok(work.await) }, async {
        async_io::Timer::after(duration).await;
        Err(io::Error::new(io::ErrorKind::TimedOut, "deadline"))
    })
    .await
}
