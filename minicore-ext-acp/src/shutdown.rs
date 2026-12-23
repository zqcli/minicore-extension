//! A close fence under the session map lock and a bounded record of cleanup failures.
use minicore_host_protocol::{Fault, FaultKind};
use std::sync::{
    Mutex,
    atomic::{AtomicBool, Ordering},
};
use tokio::task::{JoinError, JoinSet};

#[derive(Default)]
pub(crate) struct ShutdownTracker {
    closing: AtomicBool,
    tasks: Mutex<JoinSet<Result<(), Fault>>>,
    failure: Mutex<Option<Fault>>,
}
impl ShutdownTracker {
    pub fn closing(&self) -> bool {
        self.closing.load(Ordering::Acquire)
    }
    pub fn stop_new_business(&self) {
        self.closing.store(true, Ordering::Release);
    }
    pub fn record(&self, fault: Fault) {
        self.failure.lock().unwrap().get_or_insert(fault);
    }
    fn observe(&self, joined: Result<Result<(), Fault>, JoinError>) {
        match joined {
            Ok(Ok(())) => {}
            Ok(Err(fault)) => self.record(fault),
            Err(_) => self.record(Fault::new(
                FaultKind::HostLifecycleUnavailable,
                "unconfirmed ACP cleanup",
            )),
        }
    }
    pub fn spawn(&self, cleanup: impl Future<Output = Result<(), Fault>> + Send + 'static) {
        let mut tasks = self.tasks.lock().unwrap();
        while let Some(done) = tasks.try_join_next() {
            self.observe(done);
        }
        tasks.spawn(cleanup);
    }
    // Called after the driver has drained all in-flight requests and detached slots.
    pub async fn drain(&self) -> Result<(), Fault> {
        let mut tasks = std::mem::take(&mut *self.tasks.lock().unwrap());
        while let Some(done) = tasks.join_next().await {
            self.observe(done);
        }
        self.failure.lock().unwrap().clone().map_or(Ok(()), Err)
    }
}
