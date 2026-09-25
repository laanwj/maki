use std::future::pending;
#[cfg(test)]
use std::sync::atomic::AtomicBool;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use maki_agent::mcp::transport::{FlashSubscription, LogSubscription};
use maki_agent::mcp::{LOG_NOTIFICATION_METHOD, LogPayload, McpHandle, executor};
use maki_lua::UiAction;
use maki_storage::log::LogSink;
use rmcp::RoleServer;
use rmcp::model::{CustomNotification, ServerNotification};
#[allow(deprecated)]
use rmcp::model::{LoggingLevel, LoggingMessageNotification, LoggingMessageNotificationParam};
use rmcp::service::{Peer, RunningServiceCancellationToken};
use serde_json::{Value, json};
#[cfg(test)]
use tokio::sync::Notify;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

pub(crate) const LOG_QUEUE_CAPACITY: usize = 1024;

struct BrainTarget {
    id: u64,
    peer: Peer<RoleServer>,
    send_cancel: CancellationToken,
    service_cancel: Mutex<Option<RunningServiceCancellationToken>>,
    #[cfg(test)]
    fail_next_log: AtomicBool,
}

pub(crate) struct BrainTargets {
    current: Mutex<Option<Arc<BrainTarget>>>,
    changes: watch::Sender<Option<Arc<BrainTarget>>>,
    next_id: AtomicU64,
    #[cfg(test)]
    dropped_flashes: AtomicU64,
    #[cfg(test)]
    flash_dropped: Notify,
}

pub(crate) struct BrainLease {
    id: u64,
    targets: Arc<BrainTargets>,
}

pub(crate) struct LogWorker {
    task: Option<JoinHandle<()>>,
}

pub(crate) fn start_log_dispatcher() -> (mpsc::Sender<Value>, Arc<BrainTargets>, LogWorker) {
    let (sender, receiver) = mpsc::channel(LOG_QUEUE_CAPACITY);
    let (changes, current) = watch::channel(None);
    let targets = Arc::new(BrainTargets {
        current: Mutex::new(None),
        changes,
        next_id: AtomicU64::new(1),
        #[cfg(test)]
        dropped_flashes: AtomicU64::new(0),
        #[cfg(test)]
        flash_dropped: Notify::new(),
    });
    let worker_targets = Arc::clone(&targets);
    let task = tokio::spawn(dispatch_logs(receiver, current, worker_targets));
    (sender, targets, LogWorker { task: Some(task) })
}

impl BrainTargets {
    #[cfg(test)]
    pub(crate) fn disconnected() -> Arc<Self> {
        let (changes, _current) = watch::channel(None);
        Arc::new(Self {
            current: Mutex::new(None),
            changes,
            next_id: AtomicU64::new(1),
            #[cfg(test)]
            dropped_flashes: AtomicU64::new(0),
            #[cfg(test)]
            flash_dropped: Notify::new(),
        })
    }

    pub(crate) fn acquire(
        self: &Arc<Self>,
        peer: Peer<RoleServer>,
        service_cancel: RunningServiceCancellationToken,
    ) -> BrainLease {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let target = Arc::new(BrainTarget {
            id,
            peer,
            send_cancel: CancellationToken::new(),
            service_cancel: Mutex::new(Some(service_cancel)),
            #[cfg(test)]
            fail_next_log: AtomicBool::new(false),
        });
        let retired = {
            let mut current = self.current.lock().unwrap_or_else(PoisonError::into_inner);
            current.replace(Arc::clone(&target))
        };
        if let Some(retired) = retired {
            retired.cancel();
        }
        self.changes.send_replace(Some(target));
        BrainLease {
            id,
            targets: Arc::clone(self),
        }
    }

    fn current(&self) -> Option<Arc<BrainTarget>> {
        self.current
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn retire(&self, id: u64) {
        let target = {
            let mut current = self.current.lock().unwrap_or_else(PoisonError::into_inner);
            if !current.as_ref().is_some_and(|target| target.id == id) {
                return;
            }
            current.take()
        };
        if let Some(target) = target {
            target.cancel();
        }
        self.publish_retirement(id);
    }

    fn publish_retirement(&self, id: u64) {
        self.changes.send_if_modified(|current| match current {
            Some(target) if target.id != id => false,
            current => {
                *current = None;
                true
            }
        });
    }

    #[cfg(test)]
    pub(crate) fn current_id(&self) -> Option<u64> {
        self.current().map(|target| target.id)
    }

    #[cfg(test)]
    pub(crate) fn force_stale_retirement(&self, id: u64) {
        self.publish_retirement(id);
    }

    #[cfg(test)]
    pub(crate) async fn wait_until_connected(&self) {
        let mut current = self.changes.subscribe();
        loop {
            if current.borrow_and_update().is_some() {
                return;
            }
            if current.changed().await.is_err() {
                return;
            }
        }
    }

    #[cfg(test)]
    pub(crate) async fn wait_until_disconnected(&self) {
        let mut current = self.changes.subscribe();
        loop {
            if current.borrow_and_update().is_none() {
                return;
            }
            if current.changed().await.is_err() {
                return;
            }
        }
    }

    #[cfg(test)]
    pub(crate) async fn wait_for_dropped_flash(&self) {
        loop {
            let changed = self.flash_dropped.notified();
            if self.dropped_flashes.load(Ordering::Relaxed) > 0 {
                return;
            }
            changed.await;
        }
    }

    #[cfg(test)]
    fn note_dropped_flash(&self) {
        self.dropped_flashes.fetch_add(1, Ordering::Relaxed);
        self.flash_dropped.notify_one();
    }

    #[cfg(test)]
    pub(crate) fn fail_next_log(&self) {
        self.current()
            .expect("a current brain")
            .fail_next_log
            .store(true, Ordering::Relaxed);
    }

    async fn flash(&self, text: String) {
        let Some(target) = self.current() else {
            #[cfg(test)]
            self.note_dropped_flash();
            return;
        };
        if !target.send_flash(text).await {
            self.retire(target.id);
        }
    }
}

impl BrainTarget {
    fn cancel(&self) {
        self.send_cancel.cancel();
        if let Some(cancel) = self
            .service_cancel
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            cancel.cancel();
        }
    }

    async fn send_notification(&self, notification: ServerNotification) -> bool {
        tokio::select! {
            biased;
            () = self.send_cancel.cancelled() => false,
            result = self.peer.send_notification(notification) => result.is_ok(),
        }
    }

    async fn send_log(&self, record: Value) -> bool {
        #[cfg(test)]
        if self.fail_next_log.swap(false, Ordering::Relaxed) {
            return false;
        }
        self.send_notification(ServerNotification::CustomNotification(
            CustomNotification::new(LOG_NOTIFICATION_METHOD, Some(json!(LogPayload { record }))),
        ))
        .await
    }

    #[allow(deprecated)]
    async fn send_flash(&self, text: String) -> bool {
        let params =
            LoggingMessageNotificationParam::new(LoggingLevel::Info, json!({ "flash": text }));
        self.send_notification(ServerNotification::LoggingMessageNotification(
            LoggingMessageNotification::new(params),
        ))
        .await
    }
}

impl Drop for BrainLease {
    fn drop(&mut self) {
        self.targets.retire(self.id);
    }
}

impl LogWorker {
    pub(crate) async fn stop(mut self) {
        let Some(task) = self.task.take() else {
            return;
        };
        task.abort();
        match task.await {
            Ok(()) => {}
            Err(error) if error.is_cancelled() => {}
            Err(error) => tracing::warn!(%error, "executor log dispatcher failed"),
        }
    }
}

impl Drop for LogWorker {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

async fn dispatch_logs(
    mut records: mpsc::Receiver<Value>,
    mut current: watch::Receiver<Option<Arc<BrainTarget>>>,
    targets: Arc<BrainTargets>,
) {
    let mut held = None;
    loop {
        let target = current.borrow_and_update().clone();
        if held.is_none() {
            let received = tokio::select! {
                biased;
                changed = current.changed() => {
                    if changed.is_err() {
                        break;
                    }
                    continue;
                }
                record = records.recv() => record,
            };
            match received {
                Some(record) => held = Some(record),
                None => break,
            }
            continue;
        }
        let Some(target) = target else {
            if current.changed().await.is_err() {
                break;
            }
            continue;
        };
        let record = held.as_ref().expect("a record is held above");
        if target.send_log(record.clone()).await {
            held = None;
        } else {
            targets.retire(target.id);
        }
    }
}

pub(crate) async fn forward_flashes(
    mut actions: UnboundedReceiver<UiAction>,
    targets: Arc<BrainTargets>,
) {
    let mut changes = targets.changes.subscribe();
    changes.borrow_and_update();
    loop {
        tokio::select! {
            biased;
            changed = changes.changed() => {
                if changed.is_err() {
                    break;
                }
                while let Ok(_action) = actions.try_recv() {
                    #[cfg(test)]
                    if matches!(_action, UiAction::Flash(_)) {
                        targets.note_dropped_flash();
                    }
                }
            }
            action = actions.recv() => {
                match action {
                    Some(UiAction::Flash(text)) => targets.flash(text).await,
                    Some(_) => {}
                    None => break,
                }
            }
        }
    }
}

async fn next_queued_flash(subscription: &mut Option<FlashSubscription>) -> Option<String> {
    match subscription {
        Some(subscription) => subscription.recv().await,
        None => pending().await,
    }
}

async fn next_queued_log(subscription: &mut Option<LogSubscription>) -> Option<Value> {
    match subscription {
        Some(subscription) => subscription.recv().await,
        None => pending().await,
    }
}

pub(crate) struct ExecutorLogDrain {
    stop: CancellationToken,
    task: Option<JoinHandle<()>>,
}

impl ExecutorLogDrain {
    pub(crate) fn start(handle: Option<&McpHandle>, sink: Option<LogSink>) -> Option<Self> {
        let subscriptions =
            handle?.watch_notifications(executor::EXECUTOR_SERVER_NAME, sink.is_some())?;
        let mut flashes = Some(subscriptions.flashes);
        let mut logs = subscriptions.logs;
        let stop = CancellationToken::new();
        let task_stop = stop.clone();
        let task = tokio::spawn(async move {
            let mut malformed_warned = false;
            loop {
                tokio::select! {
                    biased;
                    () = task_stop.cancelled() => {
                        if let Some(flashes) = &mut flashes {
                            for message in flashes.drain() {
                                eprintln!("{message}");
                            }
                        }
                        if let (Some(sink), Some(logs)) = (&sink, &mut logs) {
                            while let Ok(record) = logs.try_recv() {
                                maki_ui::write_executor_log(sink, record, &mut malformed_warned);
                            }
                        }
                        break;
                    }
                    message = next_queued_flash(&mut flashes) => {
                        match message {
                            Some(message) => eprintln!("{message}"),
                            None => flashes = None,
                        }
                    }
                    record = next_queued_log(&mut logs) => {
                        match record {
                            Some(record) => {
                                if let Some(sink) = &sink {
                                    maki_ui::write_executor_log(sink, record, &mut malformed_warned);
                                }
                            }
                            None => logs = None,
                        }
                    }
                }
            }
        });
        Some(Self {
            stop,
            task: Some(task),
        })
    }

    pub(crate) async fn stop(mut self) {
        self.stop.cancel();
        if let Some(task) = self.task.take()
            && let Err(error) = task.await
        {
            tracing::warn!(%error, "executor log drain failed");
        }
    }
}

impl Drop for ExecutorLogDrain {
    fn drop(&mut self) {
        self.stop.cancel();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}
