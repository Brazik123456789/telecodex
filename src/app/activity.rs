//! Cosmetic turn UI only: never starts, retries or resumes provider work.
use super::*;
use crate::config::{ActivityHost, ActivityProvider};
use crate::telegram::{ActivityCleanupLease, ActivityOutboundError, ActivityPresence};

// Fixed trusted HTML for the qualified bot, never derived from user input.
const WORKING_HTML: &str = crate::telegram::ACTIVITY_WORKING_HTML;

const TICK: Duration = Duration::from_secs(4);
const REANCHOR: Duration = Duration::from_secs(18);
const IO_DEADLINE: Duration = crate::telegram::ACTIVITY_HTTP_DEADLINE;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Phase {
    Preparing,
    Voice,
    Running,
    Waiting,
    Paused,
    Unknown,
    Stopped,
}

#[derive(Default, Clone, Copy)]
struct SegmentState {
    suspended: bool,
    final_published: bool,
    final_streaming: bool,
    continuation: bool,
    terminal: bool,
    fenced: bool,
}
#[derive(Default)]
struct AnchorSignal {
    lifetime: CancellationToken,
    segment: StdMutex<CancellationToken>,
    status: StdMutex<SegmentState>,
    urgent: std::sync::atomic::AtomicBool,
    wake: tokio::sync::Notify,
}

struct DeleteRecovery {
    message: i64,
    ready_at: Instant,
}

pub(super) struct Activity {
    shared: Arc<AppShared>,
    key: SessionKey,
    turn_id: i64,
    message: Option<i64>,
    phase: Arc<StdMutex<Phase>>,
    cancel: CancellationToken,
    cleanup_started: bool,
    anchor_signal: Arc<AnchorSignal>,
    frame: usize,
    last_text: String,
    anchor_at: Instant,
    backoff: Option<Instant>,
    disabled: bool,
    // Only a known qualified receipt after uncertain Delete is recoverable.
    // Fatal storage and unknown Send never acquire this capability.
    delete_recovery: Option<DeleteRecovery>,
    probe_budget: u8,
}

#[derive(Clone)]
pub(super) struct ActivityHandle {
    anchor_signal: Arc<AnchorSignal>,
    telegram: TelegramClient,
    chat_id: i64,
    state: Arc<Mutex<Activity>>,
    phase: Arc<StdMutex<Phase>>,
    cancel: CancellationToken,
}
impl ActivityHandle {
    // Only the exact active turn's accepted owner update calls this, after ACK.
    pub(super) fn accepted_update(&self) {
        let mut status = self.anchor_signal.status.lock().unwrap();
        if status.terminal || status.fenced || self.anchor_signal.lifetime.is_cancelled() {
            return;
        }
        if status.suspended || status.final_streaming {
            status.continuation = true;
        }
        self.anchor_signal
            .urgent
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.anchor_signal.wake.notify_one();
    }
    // Private work authorizes continuation only; it is not a visible publication.
    pub(super) fn qualified_work(&self) {
        let mut status = self.anchor_signal.status.lock().unwrap();
        if status.terminal || status.fenced || self.anchor_signal.lifetime.is_cancelled() {
            return;
        }
        if status.suspended || status.final_streaming {
            status.continuation = true;
            self.anchor_signal.wake.notify_one();
        }
    }
    // A confirmed UI publication only moves an existing live marker. It grants no continuation.
    pub(super) fn published_ui(&self) {
        let status = self.anchor_signal.status.lock().unwrap();
        if status.terminal
            || status.fenced
            || status.suspended
            || self.anchor_signal.lifetime.is_cancelled()
        {
            return;
        }
        self.anchor_signal
            .urgent
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.anchor_signal.wake.notify_one();
    }
    pub(super) fn begin_final(&self) {
        self.anchor_signal.status.lock().unwrap().final_streaming = true;
    }
    pub(super) fn final_published(&self) {
        self.anchor_signal.status.lock().unwrap().final_published = true;
        self.anchor_signal.wake.notify_one();
    }
    pub(super) async fn suspend_for_final(&self) {
        {
            let mut status = self.anchor_signal.status.lock().unwrap();
            if status.terminal {
                return;
            }
            status.suspended = true;
            status.final_streaming = false;
            status.final_published = false;
        }
        self.anchor_signal.segment.lock().unwrap().cancel();
        let lease = self.telegram.begin_activity_cleanup(self.chat_id);
        let result = tokio::time::timeout(IO_DEADLINE, async {
            let mut activity = self.state.lock().await;
            let safe = activity.cleanup_anchor(&lease).await;
            (
                safe && !activity.disabled,
                activity.delete_recovery.is_some(),
            )
        })
        .await;
        let recoverable = match result {
            Ok((true, _)) => return,
            Ok((false, recoverable)) => recoverable,
            Err(_) => self
                .state
                .try_lock()
                .is_ok_and(|activity| activity.delete_recovery.is_some()),
        };
        if !recoverable {
            self.anchor_signal.status.lock().unwrap().fenced = true;
        }
    }
    pub(super) fn phase(&self, phase: Phase) {
        set_phase(&self.phase, phase);
    }
    pub(super) async fn stop(&self) {
        self.anchor_signal.status.lock().unwrap().terminal = true;
        self.anchor_signal.lifetime.cancel();
        self.anchor_signal.segment.lock().unwrap().cancel();
        // Priority exists before cancellation/mutex wait and expires with this stop.
        let cleanup = self.telegram.begin_activity_cleanup(self.chat_id);
        // Cancel positively pre-HTTP waits before trying to acquire a tick's mutex.
        self.cancel.cancel();
        self.phase(Phase::Stopped);
        let _ = tokio::time::timeout(IO_DEADLINE, async {
            self.state.lock().await.stop_with_lease(&cleanup).await;
        })
        .await;
    }
}
fn set_phase(state: &StdMutex<Phase>, phase: Phase) {
    let mut current = state.lock().expect("activity phase mutex poisoned");
    if *current != Phase::Stopped {
        *current = phase;
    }
}

pub(super) struct ActivityTask(CancellationToken);
impl Drop for ActivityTask {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

impl Activity {
    pub(super) async fn start(
        shared: Arc<AppShared>,
        key: SessionKey,
        turn_id: i64,
        turn_cancel: CancellationToken,
    ) -> (ActivityHandle, ActivityTask) {
        let telegram = shared.telegram.clone();
        let cancel = turn_cancel.child_token();
        let phase = Arc::new(StdMutex::new(Phase::Preparing));
        let segment = cancel.child_token();
        let anchor_signal = Arc::new(AnchorSignal {
            lifetime: cancel.clone(),
            segment: StdMutex::new(segment.clone()),
            ..Default::default()
        });
        let activity = Arc::new(Mutex::new(Self {
            shared,
            key,
            turn_id,
            message: None,
            phase: phase.clone(),
            cancel: segment,
            cleanup_started: false,
            anchor_signal: anchor_signal.clone(),
            frame: 0,
            last_text: String::new(),
            anchor_at: Instant::now(),
            backoff: None,
            disabled: false,
            delete_recovery: None,
            probe_budget: 2,
        }));
        let task_cancel = cancel.clone();
        let state = activity.clone();
        let wake = anchor_signal.clone();
        crate::telegram::spawn_with_private_output(async move {
            // Cosmetic HTTP must not delay native/provider preparation or start.
            state.lock().await.tick().await;
            loop {
                tokio::select! {
                    _ = task_cancel.cancelled() => break,
                    _ = sleep(TICK) => {},
                    _ = wake.wake.notified() => {},
                }
                let mut activity = state.lock().await;
                if activity.current_phase() == Phase::Stopped {
                    break;
                }
                activity.tick().await;
            }
        });
        (
            ActivityHandle {
                anchor_signal,
                telegram,
                chat_id: key.chat_id,
                state: activity,
                phase,
                cancel: cancel.clone(),
            },
            ActivityTask(cancel),
        )
    }

    fn current_phase(&self) -> Phase {
        *self.phase.lock().expect("activity phase mutex poisoned")
    }
    pub(super) fn phase(&mut self, phase: Phase) {
        set_phase(&self.phase, phase);
    }

    #[cfg(test)]
    async fn stop(&mut self) {
        let cleanup = self
            .shared
            .telegram
            .begin_activity_cleanup(self.key.chat_id);
        self.stop_with_lease(&cleanup).await;
    }

    async fn stop_with_lease(&mut self, lease: &ActivityCleanupLease) {
        if self.cleanup_started {
            return;
        }
        self.cleanup_started = true;
        self.anchor_signal.status.lock().unwrap().terminal = true;
        self.anchor_signal.lifetime.cancel();
        self.cancel.cancel();
        self.phase(Phase::Stopped);
        if !self.anchor_signal.status.lock().unwrap().fenced {
            self.cleanup_anchor(lease).await;
        }
    }

    async fn cleanup_anchor(&mut self, lease: &ActivityCleanupLease) -> bool {
        // Cleanup is cosmetic. Keep the durable receipt on failure for startup recovery.
        if let Some(message) = self.message {
            let already_uncertain = self
                .delete_recovery
                .as_ref()
                .is_some_and(|r| r.message == message);
            let eligible = self.shared.config.telegram.activity_send_v1
                && (!self.disabled || already_uncertain)
                && !self.anchor_signal.lifetime.is_cancelled()
                && !self.anchor_signal.status.lock().unwrap().terminal;
            if eligible {
                self.mark_uncertain_delete(message);
            }
            let mut pre_http_reject = false;
            let cleanup = async {
                let deleted = if already_uncertain {
                    false
                } else {
                    match self
                        .shared
                        .telegram
                        .delete_activity_cleanup(lease, message)
                        .await
                    {
                        Ok(true) => true,
                        Err(
                            ActivityOutboundError::NotDispatched(_)
                            | ActivityOutboundError::Deferred(_),
                        ) => {
                            pre_http_reject = true;
                            false
                        }
                        _ => false,
                    }
                };
                if deleted {
                    true
                } else {
                    let _ = self
                        .shared
                        .telegram
                        .edit_activity_cleanup(
                            lease,
                            message,
                            text(&self.shared.config.telegram, Phase::Stopped, 0),
                        )
                        .await;
                    false
                }
            };
            if !matches!(tokio::time::timeout(IO_DEADLINE, cleanup).await, Ok(true)) {
                if pre_http_reject && !already_uncertain {
                    self.delete_recovery = None;
                }
                return false;
            }
            self.delete_recovery = None;
            let retired = if self.shared.config.telegram.activity_send_v1 {
                self.shared
                    .store
                    .retire_activity_anchor(self.turn_id, self.key, message)
            } else {
                self.shared.store.activity_clear(self.turn_id)
            };
            if retired.is_err() {
                self.disabled = true;
                return false;
            }
            if eligible {
                self.disabled = false;
            }
            self.message = None;
        }
        true
    }

    async fn tick(&mut self) {
        {
            let mut status = self.anchor_signal.status.lock().unwrap();
            if status.terminal || status.fenced || self.anchor_signal.lifetime.is_cancelled() {
                return;
            }
            if status.suspended {
                if !status.final_published
                    || !status.continuation
                    || (self.delete_recovery.is_none() && (self.disabled || self.message.is_some()))
                {
                    return;
                }
                if self.delete_recovery.is_none() {
                    self.cancel = self.anchor_signal.lifetime.child_token();
                    *self.anchor_signal.segment.lock().unwrap() = self.cancel.clone();
                    status.suspended = false;
                    status.continuation = false;
                }
            }
        }
        if self.delete_recovery.is_some() && !self.recover_delete().await {
            return;
        }
        if self.disabled
            || self.current_phase() == Phase::Stopped
            || self.backoff.is_some_and(|t| t > Instant::now())
        {
            return;
        }
        if self.message.is_some()
            && ((self
                .anchor_signal
                .urgent
                .load(std::sync::atomic::Ordering::SeqCst))
                || (self.anchor_at.elapsed() >= REANCHOR
                    && self
                        .shared
                        .store
                        .activity_needs_anchor(self.turn_id)
                        .unwrap_or(false)))
        {
            // Clear before IO: an ACK arriving during deletion/send remains pending.
            self.anchor_signal
                .urgent
                .store(false, std::sync::atomic::Ordering::SeqCst);
            let message = self.message.expect("checked receipt");
            match self
                .shared
                .telegram
                .delete_activity_anchor(self.key.chat_id, message, &self.cancel)
                .await
            {
                Ok(true) => {}
                Err(ActivityOutboundError::Deferred(_)) => {
                    // No HTTP occurred: retain the known anchor for final cleanup.
                    // A suspended segment may safely rearm after confirmed cleanup.
                    return;
                }
                _ => {
                    // No replacement without a separate typed positive proof.
                    self.mark_uncertain_delete(message);
                    self.disabled = true;
                    return;
                }
            }
            if self.shared.config.telegram.activity_send_v1
                && self
                    .shared
                    .store
                    .retire_activity_anchor(self.turn_id, self.key, message)
                    .is_err()
            {
                self.disabled = true;
                return;
            }
            self.message = None;
        }
        let frame = self.frame;
        let preview = text(&self.shared.config.telegram, self.current_phase(), frame);
        self.frame = (self.frame + 1) % 3;
        if self.message.is_some() && self.last_text == preview {
            return;
        }
        let phase = self.phase.clone();
        let anchor_signal = self.anchor_signal.clone();
        let config = &self.shared.config.telegram;
        let mut sent_text = None;
        let mut send_proof = None;
        let mut prepare_text = |target: &mut String| -> Result<()> {
            let current = *phase.lock().expect("activity phase mutex poisoned");
            anyhow::ensure!(current != Phase::Stopped, "activity stopped before HTTP");
            *target = text(config, current, frame);
            sent_text = Some(target.clone());
            Ok(())
        };
        let result = if let Some(message) = self.message {
            self.shared
                .telegram
                .edit_activity_message(
                    EditMessageText::html(self.key.chat_id, message, preview),
                    &self.cancel,
                    |request| prepare_text(&mut request.text),
                )
                .await
        } else {
            let shared = self.shared.clone();
            let turn_id = self.turn_id;
            let key = self.key;
            let request = SendMessage::html(
                key.chat_id,
                Some(key.thread_id).filter(|id| *id != 0),
                preview,
            );
            if config.activity_send_v1 {
                self.shared
                    .telegram
                    .send_qualified_activity_message(request, &self.cancel, |request| {
                        prepare_text(&mut request.text)?;
                        // This new anchor follows all publications known before HTTP.
                        // A genuinely later publication sets the flag again.
                        anchor_signal
                            .urgent
                            .store(false, std::sync::atomic::Ordering::SeqCst);
                        let proof = shared.store.begin_activity_send(
                            turn_id,
                            key,
                            &crate::activity_send::payload_sha256(request)?,
                        )?;
                        send_proof = Some(proof.clone());
                        Ok(proof)
                    })
                    .await
            } else {
                self.shared
                    .telegram
                    .send_activity_message(request, &self.cancel, |request| {
                        prepare_text(&mut request.text)?;
                        anchor_signal
                            .urgent
                            .store(false, std::sync::atomic::Ordering::SeqCst);
                        shared.store.activity_intent(turn_id, key)
                    })
                    .await
            }
        };
        match result {
            Ok(message) => {
                if message.message_id <= 0
                    || message.chat.id != self.key.chat_id
                    || message.message_thread_id.unwrap_or(0) != self.key.thread_id
                {
                    if let Some(proof) = &send_proof {
                        let _ = self.shared.store.activity_send_outcome(proof, "unknown");
                    }
                    self.disabled = true;
                    return;
                }
                if self.message.is_none() {
                    if let Some(proof) = &send_proof {
                        if self
                            .shared
                            .store
                            .activity_send_receipt(proof, &message)
                            .is_err()
                        {
                            let _ = self.shared.store.activity_send_outcome(proof, "unknown");
                            self.disabled = true;
                            return;
                        }
                    }
                    self.message = Some(message.message_id);
                    self.anchor_at = Instant::now();
                    if send_proof.is_none()
                        && self
                            .shared
                            .store
                            .activity_receipt(self.turn_id, message.message_id)
                            .is_err()
                    {
                        // Preserve the legacy known-ID best-effort cleanup path.
                        self.disabled = true;
                    }
                }
                self.last_text = sent_text.expect("HTTP follows activity preparation");
            }
            Err(ActivityOutboundError::Dispatched(error))
                if self.message.is_some() && super::support::is_message_not_modified(&error) =>
            {
                self.last_text = sent_text.expect("HTTP follows activity preparation");
            }
            Err(ActivityOutboundError::Dispatched(error)) => {
                // Only an actual 429 can prove that a qualified Send was rejected.
                // A 5xx retry hint remains uncertain; legacy/edit backoff is unchanged.
                let retry_after = if send_proof.is_some()
                    && super::support::telegram_status(&error)
                        != Some(reqwest::StatusCode::TOO_MANY_REQUESTS)
                {
                    None
                } else {
                    super::support::telegram_retry_after(&error)
                };
                if let Some(seconds) = retry_after {
                    if let Some(proof) = &send_proof {
                        if self
                            .shared
                            .store
                            .activity_send_outcome(proof, "rejected")
                            .is_err()
                        {
                            self.disabled = true;
                            return;
                        }
                    }
                    self.backoff = Some(
                        Instant::now() + Duration::from_secs(seconds.saturating_add(1).min(3600)),
                    );
                } else {
                    // Unknown send outcome must never cause another send.
                    if let Some(proof) = &send_proof {
                        let _ = self.shared.store.activity_send_outcome(proof, "unknown");
                    }
                    self.disabled = true;
                }
            }
            Err(ActivityOutboundError::Deferred(reason)) => {
                tracing::debug!("activity deferred before HTTP: {reason:?}");
                // A successfully issued intent must be durably retired before retry.
                self.defer_undispatched(send_proof.as_ref());
            }
            Err(ActivityOutboundError::NotDispatched(error)) => {
                tracing::debug!("activity not dispatched: {error:#}");
                let _ = self.retire_undispatched(send_proof.as_ref());
                self.disabled = true;
            }
        }
    }

    fn mark_uncertain_delete(&mut self, message: i64) {
        if self.shared.config.telegram.activity_send_v1 {
            self.delete_recovery = Some(DeleteRecovery {
                message,
                ready_at: Instant::now() + TICK,
            });
        }
    }

    fn recovery_allowed(&self) -> bool {
        let status = self.anchor_signal.status.lock().unwrap();
        !status.terminal
            && !status.fenced
            && !self.anchor_signal.lifetime.is_cancelled()
            && (!status.suspended || (status.final_published && status.continuation))
            && self.current_phase() != Phase::Stopped
    }

    /// Present retains the same marker. Absent permits one Send only after exact durable CAS.
    async fn recover_delete(&mut self) -> bool {
        let Some(recovery) = &self.delete_recovery else {
            return false;
        };
        if recovery.ready_at > Instant::now() || self.probe_budget == 0 || !self.recovery_allowed()
        {
            return false;
        }
        let message = recovery.message;
        if self.message != Some(message) {
            self.delete_recovery = None;
            self.disabled = true;
            return false;
        }
        self.probe_budget -= 1;
        let cancel = self.anchor_signal.lifetime.child_token();
        let phase = self.phase.clone();
        let signal = self.anchor_signal.clone();
        let config = &self.shared.config.telegram;
        let mut sent = None;
        let result = self
            .shared
            .telegram
            .probe_activity_message(
                EditMessageText::html(
                    self.key.chat_id,
                    message,
                    text(config, self.current_phase(), 0),
                ),
                self.key.thread_id,
                &cancel,
                |request| {
                    let status = signal.status.lock().unwrap();
                    anyhow::ensure!(
                        !status.terminal
                            && !status.fenced
                            && (!status.suspended
                                || (status.final_published && status.continuation)),
                        "activity probe held"
                    );
                    let current = *phase.lock().unwrap();
                    anyhow::ensure!(current != Phase::Stopped, "activity probe stopped");
                    request.text = text(config, current, 0);
                    sent = Some(request.text.clone());
                    Ok(())
                },
            )
            .await;
        if !self.recovery_allowed() || cancel.is_cancelled() {
            return false;
        }
        if result == ActivityPresence::Unknown {
            self.delete_recovery.as_mut().unwrap().ready_at = Instant::now() + TICK;
            return false;
        }
        if result == ActivityPresence::Absent {
            if self
                .shared
                .store
                .retire_activity_anchor(self.turn_id, self.key, message)
                .is_err()
            {
                self.delete_recovery = None;
                self.disabled = true;
                return false;
            }
            self.message = None;
            self.last_text.clear();
        } else {
            self.last_text = sent.expect("positive probe follows HTTP preparation");
            self.backoff = Some(Instant::now() + TICK);
            self.anchor_signal
                .urgent
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
        self.delete_recovery = None;
        self.disabled = false;
        let mut status = self.anchor_signal.status.lock().unwrap();
        if status.suspended {
            self.cancel = self.anchor_signal.lifetime.child_token();
            *self.anchor_signal.segment.lock().unwrap() = self.cancel.clone();
            status.suspended = false;
            status.continuation = false;
        }
        result == ActivityPresence::Absent
    }

    fn defer_undispatched(&mut self, proof: Option<&crate::activity_send::ActivitySendProof>) {
        if self.retire_undispatched(proof).is_err() {
            self.disabled = true;
            return;
        }
        // One bounded queue wait per attempt, paced even on urgent wakeups.
        // Suspended segments remain eligible only through tick's existing gates.
        self.backoff = Some(Instant::now() + TICK);
    }

    fn retire_undispatched(
        &self,
        proof: Option<&crate::activity_send::ActivitySendProof>,
    ) -> Result<()> {
        if let Some(proof) = proof {
            self.shared.store.activity_send_outcome(proof, "aborted")?;
        } else if self.message.is_none() && !self.shared.config.telegram.activity_send_v1 {
            self.shared.store.activity_clear(self.turn_id)?;
        }
        Ok(())
    }
}

fn text(config: &crate::config::TelegramConfig, phase: Phase, _frame: usize) -> String {
    if matches!(phase, Phase::Preparing | Phase::Running) {
        return WORKING_HTML.to_string();
    }
    let provider = match config.activity_provider {
        ActivityProvider::Codex => "Codex",
        ActivityProvider::Chatgpt => "ChatGPT",
        ActivityProvider::Claude => "Claude",
    };
    let host = match config.activity_host {
        ActivityHost::Local => "этот хост",
        ActivityHost::Server => "сервер",
    };
    let status = match phase {
        Phase::Voice => "обработка аудио".to_string(),
        Phase::Preparing | Phase::Running => {
            unreachable!("working phases have provider-independent trusted HTML")
        }
        Phase::Waiting => "жду вашего ответа / разрешения".to_string(),
        Phase::Paused => "выполнение приостановлено".to_string(),
        Phase::Unknown => "состояние выполнения неизвестно · /status".to_string(),
        Phase::Stopped => "индикатор остановлен · итог / статус ниже".to_string(),
    };
    format!("🖥 {provider} · {host} · {status}")
}

async fn delete(telegram: &TelegramClient, chat_id: i64, message_id: i64) -> bool {
    matches!(
        tokio::time::timeout(IO_DEADLINE, telegram.delete_message(chat_id, message_id)).await,
        Ok(Ok(true))
    )
}

pub(super) async fn recover(store: &Store, telegram: &TelegramClient) -> Result<()> {
    for (turn_id, chat_id, message_id) in store.activity_messages()? {
        if store.turn_was_private_shared(turn_id)? {
            continue;
        }
        if let Some(message_id) = message_id {
            if !delete(telegram, chat_id, message_id).await {
                // Remove the animated claim even if deletion is no longer allowed.
                let result = tokio::time::timeout(
                    IO_DEADLINE,
                    telegram.edit_message_text(EditMessageText::html(
                        chat_id,
                        message_id,
                        "Состояние выполнения неизвестно после перезапуска. /status".to_string(),
                    )),
                )
                .await;
                if !matches!(result, Ok(Ok(_))) {
                    continue;
                }
            }
        }
        // No known ID means a send could have succeeded without a receipt. Do not retry it.
        store.activity_clear(turn_id)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn preparing_and_running_glyph_and_other_phases_are_honest_and_bounded() {
        let mut config =
            toml::from_str::<crate::config::TelegramConfig>("bot_token='synthetic'").unwrap();
        assert!(!config.activity_indicator);
        for provider in [
            ActivityProvider::Codex,
            ActivityProvider::Chatgpt,
            ActivityProvider::Claude,
        ] {
            for host in [ActivityHost::Local, ActivityHost::Server] {
                config.activity_provider = provider;
                config.activity_host = host;
                for frame in [0, 1, 2, 3, usize::MAX] {
                    for phase in [Phase::Preparing, Phase::Running] {
                        assert_eq!(
                            text(&config, phase, frame),
                            r#"<tg-emoji emoji-id="5240044552785515211">💬</tg-emoji>"#
                        );
                    }
                }
                let other: Vec<_> = [
                    Phase::Voice,
                    Phase::Waiting,
                    Phase::Paused,
                    Phase::Unknown,
                    Phase::Stopped,
                ]
                .into_iter()
                .map(|phase| {
                    let label = text(&config, phase, 0);
                    assert_eq!(label, text(&config, phase, 2));
                    assert_ne!(label, WORKING_HTML);
                    assert!(!label.contains("работаю"));
                    label
                })
                .collect();
                let distinct: std::collections::HashSet<_> = other.iter().collect();
                assert_eq!(distinct.len(), other.len());
            }
        }
        assert!(TICK >= Duration::from_secs(4));
        assert!(REANCHOR >= TICK * 3);
    }
    fn delivered(id: i64) -> (u16, serde_json::Value) {
        (
            200,
            serde_json::json!({"ok":true,"result":{"message_id":id,"chat":{"id":1,"type":"private"},"message_thread_id":2}}),
        )
    }
    fn delivered_custom_emoji(id: i64) -> (u16, serde_json::Value) {
        let (status, mut response) = delivered(id);
        response["result"]["text"] = serde_json::json!("💬");
        response["result"]["entities"] = serde_json::json!([{
            "type": "custom_emoji", "offset": 0, "length": 2,
            "custom_emoji_id": "5240044552785515211"
        }]);
        (status, response)
    }
    fn deleted() -> (u16, serde_json::Value) {
        (200, serde_json::json!({"ok":true,"result":true}))
    }
    async fn fixture(
        replies: Vec<(u16, serde_json::Value)>,
    ) -> (
        Activity,
        tempfile::TempDir,
        std::thread::JoinHandle<Vec<(String, serde_json::Value)>>,
    ) {
        fixture_protocol(replies, false).await
    }
    async fn fixture_protocol(
        replies: Vec<(u16, serde_json::Value)>,
        qualified: bool,
    ) -> (
        Activity,
        tempfile::TempDir,
        std::thread::JoinHandle<Vec<(String, serde_json::Value)>>,
    ) {
        fixture_before_reply(replies, qualified, |_| {}).await
    }
    async fn fixture_before_reply(
        mut replies: Vec<(u16, serde_json::Value)>,
        qualified: bool,
        before_reply: impl FnMut(usize) + Send + 'static,
    ) -> (
        Activity,
        tempfile::TempDir,
        std::thread::JoinHandle<Vec<(String, serde_json::Value)>>,
    ) {
        replies.insert(0,(200,serde_json::json!({"ok":true,"result":{"id":123,"is_bot":true,"first_name":"Fixture"}})));
        if qualified {
            replies.insert(1,(200,serde_json::json!({"ok":true,"result":{"protocol":"brazikai-activity","schema":1,"activity_send_v1":true,"native_op_proof":true,"cosmetic_ledger":true}})));
        }
        let (api, server) = crate::telegram::tests::serve_api_before_reply(replies, before_reply);
        let dir = tempfile::tempdir().unwrap();
        let config: Config = toml::from_str(&format!("db_path='{}'\n[telegram]\nbot_token='synthetic'\napi_base='{api}'\nactivity_indicator=true\ntrusted_broker={qualified}\nactivity_send_v1={qualified}\n[codex]\ndefault_cwd='{}'\n",dir.path().join("db").display(),dir.path().display())).unwrap();
        let app = App::bootstrap(config).await.unwrap();
        let turn_id = if qualified {
            let key = SessionKey::new(1, Some(2));
            let session = app
                .shared
                .store
                .ensure_session(key, 100, &app.shared.session_defaults)
                .unwrap();
            app.shared
                .store
                .record_turn_started(
                    session.id,
                    &TurnRequest {
                        session_key: key,
                        from_user_id: 100,
                        prompt: "synthetic input".into(),
                        runtime_instructions: None,
                        attachments: vec![],
                        review_mode: None,
                        override_search_mode: None,
                    },
                )
                .unwrap()
        } else {
            71
        };
        let lifetime = CancellationToken::new();
        let segment = lifetime.child_token();
        let anchor_signal = Arc::new(AnchorSignal {
            lifetime,
            segment: StdMutex::new(segment.clone()),
            ..Default::default()
        });
        (
            Activity {
                shared: app.shared,
                key: SessionKey {
                    chat_id: 1,
                    thread_id: 2,
                },
                turn_id,
                message: None,
                phase: Arc::new(StdMutex::new(Phase::Running)),
                cancel: segment,
                cleanup_started: false,
                anchor_signal,
                frame: 0,
                last_text: String::new(),
                anchor_at: Instant::now(),
                backoff: None,
                disabled: false,
                delete_recovery: None,
                probe_budget: 2,
            },
            dir,
            server,
        )
    }

    fn send_ops(activity: &Activity) -> Vec<(String, String, Option<i64>)> {
        let db = rusqlite::Connection::open_with_flags(
            &activity.shared.config.db_path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let mut statement = db
            .prepare("SELECT op_id,state,message_id FROM activity_send_ops ORDER BY rowid")
            .unwrap();
        statement
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }
    async fn final_message(a: &Activity) {
        a.shared
            .telegram
            .send_message(SendMessage::html(1, Some(2), "Useful final answer".into()))
            .await
            .unwrap();
    }
    fn uncertain_delete() -> (u16, serde_json::Value) {
        (502, serde_json::json!({"ok":false}))
    }
    fn probe_absent() -> (u16, serde_json::Value) {
        (
            400,
            serde_json::json!({"ok":false,"error_code":400,"description":"Bad Request: message to edit not found"}),
        )
    }
    fn allow_probe(a: &mut Activity) {
        a.delete_recovery.as_mut().unwrap().ready_at = Instant::now();
    }
    fn urgent(a: &Activity) {
        a.anchor_signal
            .urgent
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }
    fn activity_handle(a: Activity) -> ActivityHandle {
        ActivityHandle {
            anchor_signal: a.anchor_signal.clone(),
            telegram: a.shared.telegram.clone(),
            chat_id: a.key.chat_id,
            phase: a.phase.clone(),
            cancel: a.anchor_signal.lifetime.clone(),
            state: Arc::new(Mutex::new(a)),
        }
    }

    #[tokio::test]
    async fn activity_delete_probe_present_keeps_marker_until_new_confirmed_delete() {
        let (mut a, _dir, server) = fixture_protocol(
            vec![
                delivered_custom_emoji(11),
                uncertain_delete(),
                delivered_custom_emoji(11),
                deleted(),
                delivered_custom_emoji(12),
                deleted(),
            ],
            true,
        )
        .await;
        a.tick().await;
        urgent(&a);
        a.tick().await;
        assert!(a.disabled && a.delete_recovery.is_some());
        a.tick().await; // Backoff: no probe, no blind Delete/Send.
        allow_probe(&mut a);
        a.tick().await;
        assert_eq!(a.message, Some(11));
        assert!(!a.disabled);
        assert_eq!(send_ops(&a).len(), 1);
        a.backoff = None;
        a.tick().await;
        assert_eq!(a.message, Some(12));
        assert_eq!(send_ops(&a).len(), 2);
        a.stop().await;
        let calls = server.join().unwrap();
        assert_eq!(calls.len(), 8);
        assert!(calls[4].0.contains("editMessageText"));
        assert!(calls[5].0.contains("deleteMessage"));
        assert_eq!(calls[5].1["message_id"], 11);
    }
    #[tokio::test]
    async fn activity_delete_probe_absent_retires_exact_receipt_before_one_replacement() {
        let (mut a, _dir, server) = fixture_protocol(
            vec![
                delivered_custom_emoji(11),
                uncertain_delete(),
                probe_absent(),
                delivered_custom_emoji(12),
                deleted(),
            ],
            true,
        )
        .await;
        a.tick().await;
        urgent(&a);
        a.tick().await;
        allow_probe(&mut a);
        a.tick().await;
        assert_eq!(a.message, Some(12));
        assert_eq!(send_ops(&a).len(), 2);
        for _ in 0..5 {
            a.tick().await;
        }
        a.stop().await;
        let calls = server.join().unwrap();
        assert_eq!(calls.len(), 7);
        assert_eq!(
            calls
                .iter()
                .filter(|(method, _)| method.contains("sendMessage"))
                .count(),
            2
        );
        assert!(calls[4].0.contains("editMessageText"));
        assert!(calls[5].0.contains("sendMessage"));
    }
    #[tokio::test]
    async fn activity_delete_probe_unknown_is_bounded_and_never_blind_retries_delete_or_send() {
        let (mut a, _dir, server) = fixture_protocol(
            vec![
                delivered_custom_emoji(11),
                uncertain_delete(),
                delivered(11),
                (
                    403,
                    serde_json::json!({"ok":false,"error_code":403,"description":"Forbidden"}),
                ),
            ],
            true,
        )
        .await;
        a.tick().await;
        urgent(&a);
        a.tick().await;
        for _ in 0..2 {
            allow_probe(&mut a);
            a.tick().await;
        }
        assert_eq!(a.probe_budget, 0);
        assert!(a.disabled);
        assert_eq!(a.message, Some(11));
        for _ in 0..20 {
            allow_probe(&mut a);
            a.tick().await;
        }
        assert_eq!(send_ops(&a).len(), 1);
        let calls = server.join().unwrap();
        assert_eq!(calls.len(), 6);
        assert_eq!(
            calls
                .iter()
                .filter(|(m, _)| m.contains("deleteMessage"))
                .count(),
            1
        );
    }
    #[tokio::test]
    async fn activity_delete_probe_absent_retire_failure_never_replaces() {
        for stale in [false, true] {
            let (mut a, _dir, server) = fixture_protocol(
                vec![
                    delivered_custom_emoji(11),
                    uncertain_delete(),
                    probe_absent(),
                ],
                true,
            )
            .await;
            a.tick().await;
            urgent(&a);
            a.tick().await;
            let conn = rusqlite::Connection::open(&a.shared.config.db_path).unwrap();
            if stale {
                conn.execute("UPDATE activity_messages SET message_id=999", [])
                    .unwrap();
            } else {
                conn.execute_batch("CREATE TRIGGER reject_retire BEFORE DELETE ON activity_messages BEGIN SELECT RAISE(ABORT,'storage fixture'); END;").unwrap();
            }
            allow_probe(&mut a);
            a.tick().await;
            assert!(a.disabled);
            assert_eq!(a.message, Some(11));
            assert_eq!(send_ops(&a).len(), 1);
            for _ in 0..5 {
                a.tick().await;
            }
            assert_eq!(server.join().unwrap().len(), 5);
        }
    }
    #[tokio::test]
    async fn activity_delete_probe_terminal_during_positive_response_cannot_rearm_or_replace() {
        let holder = Arc::new(StdMutex::new(None::<Arc<AnchorSignal>>));
        let response_holder = holder.clone();
        let (mut a, _dir, server) = fixture_before_reply(
            vec![
                delivered_custom_emoji(11),
                uncertain_delete(),
                probe_absent(),
            ],
            true,
            move |index| {
                if index == 4 {
                    let guard = response_holder.lock().unwrap();
                    let signal = guard.as_ref().unwrap();
                    signal.status.lock().unwrap().terminal = true;
                    signal.lifetime.cancel();
                }
            },
        )
        .await;
        *holder.lock().unwrap() = Some(a.anchor_signal.clone());
        a.tick().await;
        urgent(&a);
        a.tick().await;
        allow_probe(&mut a);
        a.tick().await;
        assert!(a.disabled);
        assert_eq!(a.message, Some(11));
        assert_eq!(send_ops(&a).len(), 1);
        a.tick().await;
        assert_eq!(server.join().unwrap().len(), 5);
    }
    #[tokio::test]
    async fn activity_final_delete_probe_requires_final_publication_and_qualified_continuation() {
        let (mut a, _dir, server) = fixture_protocol(
            vec![
                delivered_custom_emoji(11),
                uncertain_delete(),
                delivered(11),
                probe_absent(),
                delivered_custom_emoji(12),
                deleted(),
            ],
            true,
        )
        .await;
        a.tick().await;
        let handle = activity_handle(a);
        handle.suspend_for_final().await;
        assert!(!handle.anchor_signal.status.lock().unwrap().fenced);
        {
            let mut a = handle.state.lock().await;
            allow_probe(&mut a);
            a.tick().await;
            assert_eq!(a.probe_budget, 2);
        }
        handle.final_published();
        {
            let mut a = handle.state.lock().await;
            a.tick().await;
            assert_eq!(a.probe_budget, 2);
        }
        handle.qualified_work();
        {
            let mut a = handle.state.lock().await;
            a.tick().await;
            assert_eq!(a.message, Some(12));
            assert_eq!(send_ops(&a).len(), 2);
        }
        handle.stop().await;
        handle.qualified_work();
        handle.final_published();
        handle.state.lock().await.tick().await;
        assert_eq!(server.join().unwrap().len(), 8);
    }
    #[tokio::test]
    async fn activity_unknown_send_and_storage_fence_never_gain_delete_recovery() {
        let (mut a, _dir, server) = fixture_protocol(vec![uncertain_delete()], true).await;
        a.tick().await;
        assert!(a.disabled);
        assert!(a.delete_recovery.is_none());
        for _ in 0..20 {
            a.tick().await;
        }
        assert_eq!(send_ops(&a)[0].1, "unknown");
        assert_eq!(server.join().unwrap().len(), 3);
        let (mut a, _dir, server) =
            fixture_protocol(vec![delivered_custom_emoji(11), deleted()], true).await;
        a.tick().await;
        rusqlite::Connection::open(&a.shared.config.db_path).unwrap().execute_batch("CREATE TRIGGER reject_retire BEFORE DELETE ON activity_messages BEGIN SELECT RAISE(ABORT,'storage fixture'); END;").unwrap();
        urgent(&a);
        a.tick().await;
        assert!(a.disabled);
        assert!(a.delete_recovery.is_none());
        for _ in 0..20 {
            a.tick().await;
        }
        assert_eq!(server.join().unwrap().len(), 4);
    }

    #[tokio::test]
    async fn qualified_replacement_queue_timeout_recovers_once_without_http_or_new_proof() {
        let (mut a, _dir, server) = fixture_protocol(
            vec![delivered(11), deleted(), delivered(12), deleted()],
            true,
        )
        .await;
        a.tick().await;
        assert_eq!(a.message, Some(11));
        a.anchor_signal
            .urgent
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let shared = a.shared.clone();
        let queued = tokio::spawn(async move {
            a.tick().await;
            a
        });
        // Observe actual successful Delete + durable retirement, then advance only
        // the positively pre-HTTP replacement wait. No fake time around HTTP.
        tokio::time::timeout(Duration::from_secs(3), async {
            while !shared.store.activity_messages().unwrap().is_empty() {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        tokio::time::pause();
        let mut a = queued.await.unwrap();
        tokio::time::resume();
        assert!(a.message.is_none());
        assert!(!a.disabled);
        assert_eq!(send_ops(&a).len(), 1); // Timeout preceded before_write.
        assert_eq!(send_ops(&a)[0].1, "known");
        for _ in 0..10 {
            a.tick().await; // Urgent signals cannot bypass the retry pace.
        }
        assert!(a.message.is_none());
        a.backoff = None; // Simulate the paced retry becoming eligible.
        a.tick().await;
        assert_eq!(a.message, Some(12));
        assert_eq!(
            send_ops(&a)
                .iter()
                .map(|op| op.1.as_str())
                .collect::<Vec<_>>(),
            vec!["known", "known"]
        );
        a.tick().await;
        a.stop().await;
        let calls = server.join().unwrap();
        assert_eq!(calls.len(), 6); // capabilities + getMe + exactly two sends/two deletes.
        assert!(calls[3].0.contains("/deleteMessage "));
        assert_eq!(calls[3].1["message_id"], 11);
        assert!(calls[4].0.contains("/sendMessage "));
    }

    #[tokio::test]
    async fn replacement_cancel_before_http_can_resume_only_after_final_gates() {
        let cancellation = Arc::new(StdMutex::new(None::<CancellationToken>));
        let during_delete = cancellation.clone();
        let (mut a, _dir, server) = fixture_before_reply(
            vec![delivered(11), deleted(), delivered(12), deleted()],
            true,
            move |index| {
                if index == 3 {
                    during_delete.lock().unwrap().as_ref().unwrap().cancel();
                }
            },
        )
        .await;
        *cancellation.lock().unwrap() = Some(a.cancel.clone());
        a.tick().await;
        a.anchor_signal
            .urgent
            .store(true, std::sync::atomic::Ordering::SeqCst);
        a.tick().await;
        assert!(a.message.is_none());
        assert!(!a.disabled);
        assert_eq!(send_ops(&a).len(), 1);
        let handle = ActivityHandle {
            anchor_signal: a.anchor_signal.clone(),
            telegram: a.shared.telegram.clone(),
            chat_id: a.key.chat_id,
            phase: a.phase.clone(),
            cancel: a.anchor_signal.lifetime.clone(),
            state: Arc::new(Mutex::new(a)),
        };
        handle.suspend_for_final().await;
        assert!(!handle.anchor_signal.status.lock().unwrap().fenced);
        handle.accepted_update();
        handle.state.lock().await.backoff = None;
        handle.state.lock().await.tick().await;
        assert!(handle.state.lock().await.message.is_none()); // final not yet confirmed
        handle.final_published();
        handle.state.lock().await.tick().await;
        assert_eq!(handle.state.lock().await.message, Some(12));
        handle.stop().await;
        handle.accepted_update();
        handle.final_published();
        handle.state.lock().await.backoff = None;
        handle.state.lock().await.tick().await; // terminal never resurrects
        assert_eq!(server.join().unwrap().len(), 6);
    }

    #[tokio::test]
    async fn deferred_issued_proof_requires_durable_abort_and_terminal_or_fenced_never_rearms() {
        for abort_failure in [false, true] {
            let (mut a, _dir, server) = fixture_protocol(vec![], true).await;
            let proof = a
                .shared
                .store
                .begin_activity_send(a.turn_id, a.key, &"a".repeat(64))
                .unwrap();
            if abort_failure {
                let db = rusqlite::Connection::open(&a.shared.config.db_path).unwrap();
                db.execute_batch("CREATE TRIGGER fixture_abort_failure BEFORE UPDATE OF state ON activity_send_ops WHEN NEW.state='aborted' BEGIN SELECT RAISE(ABORT,'synthetic abort error'); END;").unwrap();
            }
            a.defer_undispatched(Some(&proof));
            assert_eq!(a.disabled, abort_failure);
            assert_eq!(
                send_ops(&a)[0].1,
                if abort_failure { "sending" } else { "aborted" }
            );
            assert_eq!(
                a.shared.store.activity_messages().unwrap().is_empty(),
                !abort_failure
            );
            a.backoff = None;
            if abort_failure {
                a.tick().await; // Failed durable abort holds even if retry time passes.
            } else {
                a.anchor_signal.status.lock().unwrap().fenced = true;
                a.tick().await;
                a.anchor_signal.status.lock().unwrap().fenced = false;
                a.anchor_signal.lifetime.cancel();
                a.tick().await;
                a.anchor_signal.status.lock().unwrap().terminal = true;
                a.tick().await;
            }
            assert_eq!(send_ops(&a).len(), 1);
            assert_eq!(server.join().unwrap().len(), 2);
        }
    }

    #[tokio::test]
    async fn before_write_storage_failure_is_fatal_without_http_or_retry() {
        let (mut a, _dir, server) = fixture_protocol(vec![], true).await;
        let db = rusqlite::Connection::open(&a.shared.config.db_path).unwrap();
        db.execute_batch("CREATE TRIGGER fixture_intent_failure BEFORE INSERT ON activity_send_ops BEGIN SELECT RAISE(ABORT,'synthetic intent error'); END;").unwrap();
        a.tick().await;
        assert!(a.disabled);
        assert!(send_ops(&a).is_empty());
        db.execute_batch("DROP TRIGGER fixture_intent_failure;")
            .unwrap();
        a.backoff = None;
        a.tick().await;
        assert!(send_ops(&a).is_empty());
        assert_eq!(server.join().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn activity_receipt_commit_failure_preserves_legacy_cleanup_and_fences_qualified_id() {
        for qualified in [false, true] {
            let replies = if qualified {
                vec![delivered(11), delivered(12)]
            } else {
                vec![delivered(11), deleted(), delivered(12)]
            };
            let (mut a, _dir, server) = fixture_protocol(replies, qualified).await;
            let db = rusqlite::Connection::open(&a.shared.config.db_path).unwrap();
            let table = if qualified {
                "activity_send_ops"
            } else {
                "activity_messages"
            };
            db.execute_batch(&format!("CREATE TRIGGER fixture_receipt_failure BEFORE UPDATE OF state ON {table} WHEN NEW.state='known' BEGIN SELECT RAISE(ABORT,'synthetic receipt error'); END;")).unwrap();
            drop(db);
            a.tick().await;
            assert!(a.disabled);
            if qualified {
                assert!(a.message.is_none());
                assert_eq!(send_ops(&a)[0].1, "unknown");
                assert_eq!(send_ops(&a)[0].2, None);
            } else {
                assert_eq!(a.message, Some(11));
            }
            a.stop().await;
            final_message(&a).await;
            let calls = server.join().unwrap();
            assert_eq!(
                calls
                    .iter()
                    .filter(|(path, _)| path.contains("/deleteMessage "))
                    .count(),
                usize::from(!qualified)
            );
            assert_eq!(
                calls
                    .iter()
                    .filter(|(_, body)| body.get("text").and_then(|v| v.as_str())
                        == Some("Useful final answer"))
                    .count(),
                1
            );
        }
    }

    #[tokio::test]
    async fn qualified_activity_send_hash_receipt_and_private_fields_do_not_escape_to_final() {
        let (mut a, _dir, server) = fixture_protocol(
            vec![
                delivered_custom_emoji(11),
                delivered(11),
                deleted(),
                delivered(12),
            ],
            true,
        )
        .await;
        a.phase(Phase::Preparing);
        a.tick().await;
        assert!(a.current_phase() == Phase::Preparing);
        assert_eq!(send_ops(&a)[0].1, "known");
        a.phase(Phase::Running);
        assert!(a.current_phase() == Phase::Running);
        for _ in 0..6 {
            a.tick().await; // Preparing → Running must not dispatch an unchanged edit.
        }
        a.phase(Phase::Waiting);
        a.tick().await;
        a.stop().await;
        assert!(a.shared.store.activity_messages().unwrap().is_empty());
        assert_eq!(send_ops(&a)[0].2, Some(11));
        final_message(&a).await;
        let requests = server.join().unwrap();
        assert_eq!(requests.len(), 6); // Capability, send, waiting edit, cleanup, final.
        let body = &requests[2].1;
        assert_eq!(body["text"], WORKING_HTML);
        assert_eq!(body["parse_mode"], "HTML");
        let proof = &body["brazikai_activity"];
        assert_eq!(proof["schema"], 1);
        assert_eq!(proof["turn_id"], a.turn_id);
        let mut public = body.clone();
        public.as_object_mut().unwrap().remove("brazikai_activity");
        assert_eq!(
            proof["payload_sha256"],
            crate::activity_send::payload_sha256(&public).unwrap()
        );
        assert!(
            requests[3..]
                .iter()
                .all(|(_, body)| body.get("brazikai_activity").is_none())
        );
        assert_eq!(requests.last().unwrap().1["text"], "Useful final answer");
    }
    #[tokio::test]
    async fn qualified_activity_initial_unknown_is_durable_without_resend_and_final_is_independent()
    {
        let failure = (
            502,
            serde_json::json!({"ok":false,"description":"synthetic response lost","parameters":{"retry_after":0}}),
        );
        let (mut a, _dir, server) = fixture_protocol(vec![failure, delivered(12)], true).await;
        a.tick().await;
        a.tick().await;
        assert!(a.disabled);
        assert_eq!(send_ops(&a).len(), 1);
        assert_eq!(send_ops(&a)[0].1, "unknown");
        recover(&a.shared.store, &a.shared.telegram).await.unwrap();
        assert!(a.shared.store.activity_messages().unwrap().is_empty());
        assert_eq!(send_ops(&a)[0].1, "unknown");
        assert!(
            a.shared
                .store
                .begin_activity_send(a.turn_id, a.key, &"a".repeat(64))
                .is_err()
        );
        final_message(&a).await;
        let requests = server.join().unwrap();
        assert_eq!(requests.len(), 4);
        assert_eq!(requests.last().unwrap().1["text"], "Useful final answer");
    }
    #[tokio::test]
    async fn qualified_activity_invalid_scoped_receipt_stays_unknown_and_cannot_bind_message_id() {
        let invalid = (
            200,
            serde_json::json!({"ok":true,"result":{"message_id":11,"chat":{"id":1,"type":"private"},"message_thread_id":3}}),
        );
        let (mut a, _dir, server) = fixture_protocol(vec![invalid, delivered(12)], true).await;
        a.tick().await;
        a.tick().await;
        assert!(a.disabled);
        assert!(a.message.is_none());
        assert_eq!(send_ops(&a)[0].1, "unknown");
        assert_eq!(send_ops(&a)[0].2, None);
        final_message(&a).await;
        assert_eq!(server.join().unwrap().len(), 4);
    }
    #[tokio::test]
    async fn qualified_activity_reanchor_unknown_keeps_both_ops_and_does_not_send_another_replacement()
     {
        let failure = (
            502,
            serde_json::json!({"ok":false,"description":"synthetic uncertain replacement"}),
        );
        let (mut a, _dir, server) =
            fixture_protocol(vec![delivered(11), deleted(), failure, delivered(12)], true).await;
        a.tick().await;
        a.shared.store.activity_dirty(a.key).unwrap();
        a.anchor_at = Instant::now() - REANCHOR;
        a.tick().await;
        a.tick().await;
        a.stop().await;
        let ops = send_ops(&a);
        assert_eq!(ops.len(), 2);
        assert_eq!(ops[0].1, "known");
        assert_eq!(ops[1].1, "unknown");
        assert_ne!(ops[0].0, ops[1].0);
        assert!(
            a.shared
                .store
                .begin_activity_send(a.turn_id, a.key, &"a".repeat(64))
                .is_err()
        );
        final_message(&a).await;
        let requests = server.join().unwrap();
        assert_eq!(requests.len(), 6);
        let sends: Vec<_> = requests
            .iter()
            .filter(|(_, body)| body.get("brazikai_activity").is_some())
            .collect();
        assert_eq!(sends.len(), 2);
        assert_ne!(
            sends[0].1["brazikai_activity"]["op_id"],
            sends[1].1["brazikai_activity"]["op_id"]
        );
        assert_eq!(requests.last().unwrap().1["text"], "Useful final answer");
    }
    #[tokio::test]
    async fn qualified_activity_explicit_rate_rejection_has_a_fresh_op_only_after_existing_backoff()
    {
        let rejection = (
            429,
            serde_json::json!({"ok":false,"description":"synthetic retry_after","parameters":{"retry_after":0}}),
        );
        let (mut a, _dir, server) =
            fixture_protocol(vec![rejection, delivered(11), deleted()], true).await;
        a.tick().await;
        assert_eq!(send_ops(&a)[0].1, "rejected");
        assert!(!a.disabled);
        a.backoff = None;
        a.tick().await;
        let ops = send_ops(&a);
        assert_eq!(ops.len(), 2);
        assert_ne!(ops[0].0, ops[1].0);
        assert_eq!(ops[1].1, "known");
        a.stop().await;
        assert_eq!(server.join().unwrap().len(), 5);
    }

    #[tokio::test]
    async fn silent_running_ticks_waiting_is_static_and_cleanup_is_durable() {
        let (mut a, _dir, server) =
            fixture(vec![delivered_custom_emoji(11), delivered(11), deleted()]).await;
        a.tick().await;
        assert_eq!(
            a.shared.store.activity_messages().unwrap(),
            vec![(71, 1, Some(11))]
        );
        for _ in 0..6 {
            a.tick().await;
        }
        a.phase(Phase::Waiting);
        a.tick().await;
        a.tick().await;
        a.stop().await;
        a.tick().await;
        assert!(a.shared.store.activity_messages().unwrap().is_empty());
        let calls = server.join().unwrap();
        assert_eq!(
            calls
                .iter()
                .map(|c| c
                    .0
                    .split_whitespace()
                    .nth(1)
                    .unwrap()
                    .rsplit('/')
                    .next()
                    .unwrap())
                .collect::<Vec<_>>(),
            vec!["getMe", "sendMessage", "editMessageText", "deleteMessage"]
        );
        assert_eq!(calls[1].1["text"], WORKING_HTML);
        assert_eq!(calls[1].1["parse_mode"], "HTML");
        assert!(calls[2].1["text"].as_str().unwrap().contains("жду"));
    }

    #[tokio::test]
    async fn anchor_replacement_is_debounced_and_preserves_other_topics() {
        let (mut a, _dir, server) =
            fixture(vec![delivered(11), deleted(), delivered(12), deleted()]).await;
        a.tick().await;
        a.shared
            .store
            .activity_intent(
                72,
                SessionKey {
                    chat_id: 1,
                    thread_id: 3,
                },
            )
            .unwrap();
        a.shared.store.activity_receipt(72, 99).unwrap();
        a.shared.store.activity_dirty(a.key).unwrap();
        a.tick().await; // Too soon to replace.
        a.anchor_at = Instant::now() - REANCHOR;
        a.tick().await;
        assert_eq!(a.message, Some(12));
        assert!(!a.shared.store.activity_needs_anchor(71).unwrap());
        assert_eq!(a.shared.store.activity_messages().unwrap().len(), 2);
        a.stop().await;
        assert_eq!(
            a.shared.store.activity_messages().unwrap(),
            vec![(72, 1, Some(99))]
        );
        let calls = server.join().unwrap();
        assert_eq!(calls.len(), 5);
        assert!(calls[2].0.contains("/deleteMessage "));
        assert_eq!(calls[3].1["message_thread_id"], 2);
        assert_eq!(calls[3].1["text"], WORKING_HTML);
        assert_eq!(calls[3].1["parse_mode"], "HTML");
    }

    #[tokio::test]
    async fn accepted_update_reanchors_before_normal_age_and_many_signals_coalesce() {
        let (mut a, _dir, server) =
            fixture(vec![delivered(11), deleted(), delivered(12), deleted()]).await;
        a.tick().await;
        a.shared.store.activity_dirty(a.key).unwrap();
        a.anchor_at = Instant::now() - TICK;
        a.tick().await; // Untrusted generic ingress cannot bypass normal 18s age.
        assert_eq!(a.message, Some(11));
        let handle = ActivityHandle {
            anchor_signal: a.anchor_signal.clone(),
            telegram: a.shared.telegram.clone(),
            chat_id: a.key.chat_id,
            phase: a.phase.clone(),
            cancel: a.cancel.clone(),
            state: Arc::new(Mutex::new(a)),
        };
        {
            let mut a = handle.state.lock().await;
            a.anchor_at = Instant::now();
            for _ in 0..49 {
                handle.qualified_work();
            }
            a.tick().await;
            assert_eq!(a.message, Some(11));
        }
        for _ in 0..49 {
            handle.published_ui();
        }
        {
            let mut a = handle.state.lock().await;
            a.tick().await;
            assert_eq!(a.message, Some(12));
            assert!(a.anchor_at.elapsed() < REANCHOR);
            assert!(
                !a.anchor_signal
                    .urgent
                    .load(std::sync::atomic::Ordering::SeqCst)
            );
            for _ in 0..49 {
                handle.qualified_work();
            }
            for _ in 0..49 {
                a.tick().await;
            }
        }
        handle.stop().await;
        handle.accepted_update();
        handle.state.lock().await.tick().await;
        assert_eq!(server.join().unwrap().len(), 5); // one replacement, own cleanup
    }

    #[tokio::test]
    async fn final_item_suspends_then_qualified_continuation_rearms_once_after_publication() {
        let (mut a, _dir, server) = fixture_protocol(
            vec![
                delivered(11),
                deleted(),
                delivered(12),
                delivered(13),
                deleted(),
                delivered(14),
            ],
            true,
        )
        .await;
        a.tick().await;
        let handle = ActivityHandle {
            anchor_signal: a.anchor_signal.clone(),
            telegram: a.shared.telegram.clone(),
            chat_id: a.key.chat_id,
            phase: a.phase.clone(),
            cancel: a.anchor_signal.lifetime.clone(),
            state: Arc::new(Mutex::new(a)),
        };
        handle.suspend_for_final().await;
        handle.published_ui();
        assert!(!handle.anchor_signal.status.lock().unwrap().continuation); // UI publication cannot rearm.
        handle.accepted_update(); // ACK during final streaming is deferred.
        handle.state.lock().await.tick().await;
        assert!(handle.state.lock().await.message.is_none());
        handle
            .state
            .lock()
            .await
            .shared
            .telegram
            .send_message(SendMessage::html(1, Some(2), "Final item one".into()))
            .await
            .unwrap();
        handle.final_published();
        handle.phase(Phase::Waiting); // Pending questions remain honest across rearm.
        handle.state.lock().await.tick().await;
        assert_eq!(handle.state.lock().await.message, Some(13));
        handle.qualified_work(); // Invisible progress cannot bounce the newly created marker.
        handle.state.lock().await.tick().await;
        handle.suspend_for_final().await;
        handle
            .state
            .lock()
            .await
            .shared
            .telegram
            .send_message(SendMessage::html(1, Some(2), "Final item two".into()))
            .await
            .unwrap();
        handle.final_published();
        handle.stop().await;
        handle.accepted_update();
        handle.state.lock().await.tick().await; // captured late ACK after terminal cannot rearm.
        let calls = server.join().unwrap();
        assert!(calls[3].0.contains("/deleteMessage "));
        assert_eq!(calls[4].1["text"], "Final item one");
        assert!(calls[5].1["text"].as_str().unwrap().contains("жду"));
        assert!(calls[6].0.contains("/deleteMessage "));
        assert_eq!(calls[7].1["text"], "Final item two");
        assert_eq!(calls.len(), 8);
    }

    #[tokio::test]
    async fn unknown_final_cleanup_fences_rearm_but_preserves_final() {
        let (mut a, _dir, server) = fixture(vec![
            delivered(11),
            (502, serde_json::json!({"ok":false})),
            delivered(11),
            delivered(12),
        ])
        .await;
        a.tick().await;
        let handle = ActivityHandle {
            anchor_signal: a.anchor_signal.clone(),
            telegram: a.shared.telegram.clone(),
            chat_id: a.key.chat_id,
            phase: a.phase.clone(),
            cancel: a.anchor_signal.lifetime.clone(),
            state: Arc::new(Mutex::new(a)),
        };
        handle.suspend_for_final().await;
        handle.final_published();
        handle.accepted_update();
        handle.state.lock().await.tick().await;
        handle
            .state
            .lock()
            .await
            .shared
            .telegram
            .send_message(SendMessage::html(1, Some(2), "Useful final answer".into()))
            .await
            .unwrap();
        handle.stop().await;
        assert_eq!(server.join().unwrap().len(), 5);
    }

    #[tokio::test]
    async fn undispatched_reanchor_cancel_allows_rearm_after_confirmed_final_cleanup() {
        let (mut a, _dir, server) = fixture(vec![
            delivered(11),
            deleted(),
            delivered(12),
            delivered(13),
            deleted(),
        ])
        .await;
        a.tick().await;
        a.anchor_at = Instant::now() - TICK;
        let handle = ActivityHandle {
            anchor_signal: a.anchor_signal.clone(),
            telegram: a.shared.telegram.clone(),
            chat_id: a.key.chat_id,
            phase: a.phase.clone(),
            cancel: a.anchor_signal.lifetime.clone(),
            state: Arc::new(Mutex::new(a)),
        };
        handle.accepted_update();
        let (ready, waiting) = tokio::sync::oneshot::channel();
        let state = handle.state.clone();
        let queued = tokio::spawn(async move {
            let mut a = state.lock().await;
            let _ = ready.send(());
            a.tick().await;
        });
        waiting.await.unwrap();
        handle.suspend_for_final().await;
        queued.await.unwrap();
        assert!(!handle.state.lock().await.disabled);
        assert!(handle.state.lock().await.message.is_none());
        handle
            .state
            .lock()
            .await
            .shared
            .telegram
            .send_message(SendMessage::html(
                1,
                Some(2),
                "Confirmed intermediate final".into(),
            ))
            .await
            .unwrap();
        handle.final_published();
        handle.accepted_update();
        handle.state.lock().await.tick().await;
        assert_eq!(handle.state.lock().await.message, Some(13));
        handle.stop().await;
        let calls = server.join().unwrap();
        assert_eq!(calls.len(), 6);
        assert_eq!(calls[2].1["message_id"], 11);
        assert_eq!(calls[3].1["text"], "Confirmed intermediate final");
        assert_eq!(calls[5].1["message_id"], 13);
    }

    #[tokio::test]
    async fn urgent_unknown_delete_never_creates_a_replacement() {
        let (mut a, _dir, server) = fixture(vec![
            delivered(11),
            (502, serde_json::json!({"ok":false})),
            deleted(),
        ])
        .await;
        a.tick().await;
        a.anchor_signal
            .urgent
            .store(true, std::sync::atomic::Ordering::SeqCst);
        a.anchor_at = Instant::now() - TICK;
        a.tick().await;
        assert!(a.disabled);
        a.tick().await;
        assert_eq!(a.message, Some(11));
        a.stop().await;
        assert_eq!(server.join().unwrap().len(), 4);
    }

    #[tokio::test]
    async fn rate_limit_defers_and_unknown_send_never_replays() {
        let limited = (
            429,
            serde_json::json!({"ok":false,"description":"limited","parameters":{"retry_after":0}}),
        );
        let unknown = (502, serde_json::json!({"ok":false,"description":"unknown"}));
        let (mut a, _dir, server) = fixture(vec![limited, unknown]).await;
        a.tick().await;
        a.tick().await;
        assert!(!a.disabled);
        assert!(a.message.is_none());
        a.backoff = None;
        a.tick().await;
        a.tick().await;
        assert!(a.disabled);
        assert_eq!(
            a.shared.store.activity_messages().unwrap(),
            vec![(71, 1, None)]
        );
        assert_eq!(server.join().unwrap().len(), 3);
    }

    #[tokio::test]
    async fn restart_cleanup_cannot_resume_provider_work() {
        let (a, _dir, server) = fixture(vec![deleted(), deleted()]).await;
        a.shared.store.activity_intent(71, a.key).unwrap();
        a.shared.store.activity_receipt(71, 11).unwrap();
        a.shared
            .store
            .activity_intent(
                72,
                SessionKey {
                    chat_id: 1,
                    thread_id: 3,
                },
            )
            .unwrap();
        a.shared.store.activity_receipt(72, 12).unwrap();
        a.shared.store.activity_intent(73, a.key).unwrap();
        recover(&a.shared.store, &a.shared.telegram).await.unwrap();
        assert!(a.shared.store.activity_messages().unwrap().is_empty());
        let calls = server.join().unwrap();
        assert!(calls[1..].iter().all(|c| c.0.contains("/deleteMessage ")));
    }

    #[tokio::test]
    async fn failed_cleanup_retains_receipt_but_stops_all_edits() {
        let failed = (
            403,
            serde_json::json!({"ok":false,"description":"cannot delete"}),
        );
        let (mut a, _dir, server) = fixture(vec![delivered(11), failed, delivered(11)]).await;
        a.tick().await;
        a.stop().await;
        a.tick().await;
        assert!(a.current_phase() == Phase::Stopped);
        assert_eq!(
            a.shared.store.activity_messages().unwrap(),
            vec![(71, 1, Some(11))]
        );
        assert_eq!(server.join().unwrap().len(), 4);
    }
    #[tokio::test]
    async fn stop_cancels_queued_tick_before_intent_and_preserves_final() {
        let (a, _dir, server) = fixture(vec![delivered(11), delivered(12)]).await;
        a.shared
            .telegram
            .send_message(SendMessage::html(
                1,
                Some(2),
                "preceding normal message".to_string(),
            ))
            .await
            .unwrap();
        let shared = a.shared.clone();
        let handle = ActivityHandle {
            anchor_signal: a.anchor_signal.clone(),
            telegram: a.shared.telegram.clone(),
            chat_id: a.key.chat_id,
            phase: a.phase.clone(),
            cancel: a.cancel.clone(),
            state: Arc::new(Mutex::new(a)),
        };
        // Use the same handle state/cancellation as production. The clock is paused only
        // while no HTTP is expected, after the ordinary first response was received.
        tokio::time::pause();
        let (ready, waiting) = tokio::sync::oneshot::channel();
        let state = handle.state.clone();
        let tick = tokio::spawn(async move {
            let mut a = state.lock().await;
            let _ = ready.send(());
            a.tick().await;
        });
        waiting.await.unwrap();
        handle.phase(Phase::Waiting); // Does not wait behind queued network IO.
        let before = tokio::time::Instant::now();
        handle.stop().await;
        tick.await.unwrap();
        assert!(before.elapsed() < IO_DEADLINE);
        assert!(handle.state.lock().await.current_phase() == Phase::Stopped);
        assert!(shared.store.activity_messages().unwrap().is_empty());
        tokio::time::resume();
        shared
            .telegram
            .send_message(SendMessage::html(
                1,
                Some(2),
                "Useful final answer".to_string(),
            ))
            .await
            .unwrap();
        let calls = server.join().unwrap();
        assert_eq!(calls.len(), 3); // getMe, normal preceding message, final: no activity write.
        assert_eq!(calls.last().unwrap().1["text"], "Useful final answer");
    }
    #[tokio::test]
    async fn stop_cancels_queued_reanchor_and_cleans_the_known_receipt_before_final() {
        let (mut a, _dir, server) = fixture(vec![delivered(11), deleted(), delivered(12)]).await;
        a.tick().await;
        a.shared.store.activity_dirty(a.key).unwrap();
        a.anchor_at = Instant::now() - REANCHOR;
        let shared = a.shared.clone();
        let handle = ActivityHandle {
            anchor_signal: a.anchor_signal.clone(),
            telegram: a.shared.telegram.clone(),
            chat_id: a.key.chat_id,
            phase: a.phase.clone(),
            cancel: a.cancel.clone(),
            state: Arc::new(Mutex::new(a)),
        };
        let (ready, waiting) = tokio::sync::oneshot::channel();
        let state = handle.state.clone();
        let tick = tokio::spawn(async move {
            let mut a = state.lock().await;
            let _ = ready.send(());
            a.tick().await;
        });
        waiting.await.unwrap();
        let before = Instant::now();
        handle.stop().await;
        tick.await.unwrap();
        assert!(before.elapsed() < IO_DEADLINE);
        assert!(handle.state.lock().await.current_phase() == Phase::Stopped);
        assert!(shared.store.activity_messages().unwrap().is_empty());
        shared
            .telegram
            .send_message(SendMessage::html(1, Some(2), "Useful final answer".into()))
            .await
            .unwrap();
        let calls = server.join().unwrap();
        assert_eq!(calls.len(), 4); // getMe, original activity, own cleanup, final; no replacement.
        assert!(calls[2].0.contains("/deleteMessage "));
        assert_eq!(calls[2].1["message_id"], 11);
        assert_eq!(calls[3].1["text"], "Useful final answer");
    }

    #[tokio::test]
    async fn slow_initial_http_does_not_block_provider_progress_and_stop_cleans_before_final() {
        for qualified in [false, true] {
            let (started, received) = tokio::sync::oneshot::channel();
            let mut started = Some(started);
            let (release, gate) = std::sync::mpsc::channel();
            let initial_request = if qualified { 2 } else { 1 };
            let (a, _dir, server) = fixture_before_reply(
                vec![delivered_custom_emoji(11), deleted(), delivered(12)],
                qualified,
                move |index| {
                    if index == initial_request {
                        started.take().unwrap().send(()).unwrap();
                        gate.recv_timeout(Duration::from_secs(3)).unwrap();
                    }
                },
            )
            .await;
            let shared = a.shared.clone();
            let (activity, _task) = tokio::time::timeout(
                Duration::from_millis(100),
                Activity::start(shared.clone(), a.key, a.turn_id, CancellationToken::new()),
            )
            .await
            .expect("provider path must not wait for initial activity HTTP");
            tokio::time::timeout(Duration::from_secs(2), received)
                .await
                .unwrap()
                .unwrap();
            // This is the handle used by the provider event sink after start returns.
            // The first HTTP response is still withheld, with no known receipt yet.
            activity.phase(Phase::Running);
            assert!(*activity.phase.lock().unwrap() == Phase::Running);
            assert!(activity.state.try_lock().is_err());
            assert_eq!(shared.store.activity_messages().unwrap()[0].2, None);
            let stopping = activity.clone();
            let stop = tokio::spawn(async move { stopping.stop().await });
            tokio::task::yield_now().await;
            assert!(!stop.is_finished());
            release.send(()).unwrap();
            stop.await.unwrap();
            assert!(shared.store.activity_messages().unwrap().is_empty());
            final_message(&a).await;
            let calls = server.join().unwrap();
            assert_eq!(calls[initial_request].1["text"], WORKING_HTML);
            assert!(calls[initial_request + 1].0.contains("/deleteMessage "));
            assert_eq!(calls[initial_request + 1].1["message_id"], 11);
            assert_eq!(calls.last().unwrap().1["text"], "Useful final answer");
            assert_eq!(calls.len(), initial_request + 3);
        }
    }

    #[tokio::test]
    async fn owner_stop_cancels_initial_start_before_handle_or_http() {
        let (a, _dir, server) = fixture(vec![delivered(11), delivered(12)]).await;
        let shared = a.shared.clone();
        shared
            .telegram
            .send_message(SendMessage::html(
                1,
                Some(2),
                "preceding normal message".into(),
            ))
            .await
            .unwrap();
        let owner_stop = CancellationToken::new();
        let child_stop = owner_stop.clone();
        let child_shared = shared.clone();
        let (ready, waiting) = tokio::sync::oneshot::channel();
        tokio::time::pause();
        let initial = tokio::spawn(async move {
            let _ = ready.send(());
            Activity::start(
                child_shared,
                SessionKey {
                    chat_id: 1,
                    thread_id: 2,
                },
                71,
                child_stop,
            )
            .await
        });
        waiting.await.unwrap();
        let before = tokio::time::Instant::now();
        owner_stop.cancel();
        let (activity, _task) = initial.await.unwrap();
        assert!(before.elapsed() < IO_DEADLINE);
        assert!(shared.store.activity_messages().unwrap().is_empty());
        activity.stop().await;
        tokio::time::resume();
        shared
            .telegram
            .send_message(SendMessage::html(
                1,
                Some(2),
                "Cancelled before provider start".into(),
            ))
            .await
            .unwrap();
        let calls = server.join().unwrap();
        assert_eq!(calls.len(), 3); // No activity send/intent before returning the handle.
        assert_eq!(
            calls.last().unwrap().1["text"],
            "Cancelled before provider start"
        );
    }
    #[tokio::test]
    async fn queued_activity_samples_current_phase_and_remembers_actual_sent_text() {
        let (a, _dir, server) =
            fixture(vec![delivered(11), delivered(12), delivered(12), deleted()]).await;
        let shared = a.shared.clone();
        shared
            .telegram
            .send_message(SendMessage::html(
                1,
                Some(2),
                "preceding normal message".into(),
            ))
            .await
            .unwrap();
        let handle = ActivityHandle {
            anchor_signal: a.anchor_signal.clone(),
            telegram: a.shared.telegram.clone(),
            chat_id: a.key.chat_id,
            phase: a.phase.clone(),
            cancel: a.cancel.clone(),
            state: Arc::new(Mutex::new(a)),
        };
        let (ready, waiting) = tokio::sync::oneshot::channel();
        let state = handle.state.clone();
        tokio::time::pause();
        let tick = tokio::spawn(async move {
            let mut a = state.lock().await;
            let _ = ready.send(());
            a.tick().await;
        });
        waiting.await.unwrap();
        assert!(shared.store.activity_messages().unwrap().is_empty());
        handle.phase(Phase::Waiting);
        tokio::time::resume();
        tick.await.unwrap();
        let actual = text(&shared.config.telegram, Phase::Waiting, 0);
        assert_eq!(handle.state.lock().await.last_text, actual);
        handle.phase(Phase::Running);
        let (ready, waiting) = tokio::sync::oneshot::channel();
        let state = handle.state.clone();
        tokio::time::pause();
        let edit = tokio::spawn(async move {
            let mut a = state.lock().await;
            let _ = ready.send(());
            a.tick().await;
        });
        waiting.await.unwrap();
        handle.phase(Phase::Paused);
        tokio::time::resume();
        edit.await.unwrap();
        let edited = text(&shared.config.telegram, Phase::Paused, 1);
        assert_eq!(handle.state.lock().await.last_text, edited);
        handle.stop().await;
        let calls = server.join().unwrap();
        assert_eq!(calls[2].1["text"], actual);
        assert_eq!(calls[3].1["text"], edited);
        assert!(
            !calls[2..4]
                .iter()
                .any(|call| call.1["text"].as_str().unwrap().contains("работаю"))
        );
        assert!(calls[4].0.contains("/deleteMessage "));
    }
}
