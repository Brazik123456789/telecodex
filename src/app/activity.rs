//! Cosmetic turn UI only: never starts, retries or resumes provider work.
use super::*;
use crate::config::{ActivityHost, ActivityProvider};

const TICK: Duration = Duration::from_secs(4);
const REANCHOR: Duration = Duration::from_secs(18);
const IO_DEADLINE: Duration = Duration::from_secs(6);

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

pub(super) struct Activity {
    shared: Arc<AppShared>,
    key: SessionKey,
    turn_id: i64,
    message: Option<i64>,
    phase: Phase,
    frame: usize,
    last_text: String,
    anchor_at: Instant,
    backoff: Option<Instant>,
    disabled: bool,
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
    ) -> (Arc<Mutex<Self>>, ActivityTask) {
        let activity = Arc::new(Mutex::new(Self {
            shared,
            key,
            turn_id,
            message: None,
            phase: Phase::Preparing,
            frame: 0,
            last_text: String::new(),
            anchor_at: Instant::now(),
            backoff: None,
            disabled: false,
        }));
        activity.lock().await.tick().await;
        let cancel = CancellationToken::new();
        let task_cancel = cancel.clone();
        let state = activity.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = task_cancel.cancelled() => break,
                    _ = sleep(TICK) => {
                        let mut activity = state.lock().await;
                        if activity.phase == Phase::Stopped { break; }
                        activity.tick().await;
                    }
                }
            }
        });
        (activity, ActivityTask(cancel))
    }

    pub(super) fn phase(&mut self, phase: Phase) {
        if self.phase != Phase::Stopped {
            self.phase = phase;
        }
    }

    pub(super) async fn stop(&mut self) {
        if self.phase == Phase::Stopped {
            return;
        }
        self.phase = Phase::Stopped;
        // Cleanup is cosmetic. Keep the durable receipt on failure for startup recovery.
        if let Some(message) = self.message {
            let cleanup = async {
                if matches!(
                    self.shared
                        .telegram
                        .delete_message(self.key.chat_id, message)
                        .await,
                    Ok(true)
                ) {
                    true
                } else {
                    let _ = self
                        .shared
                        .telegram
                        .edit_message_text(EditMessageText::html(
                            self.key.chat_id,
                            message,
                            text(&self.shared.config.telegram, Phase::Stopped, 0),
                        ))
                        .await;
                    false
                }
            };
            if matches!(tokio::time::timeout(IO_DEADLINE, cleanup).await, Ok(true)) {
                self.message = None;
                let _ = self.shared.store.activity_clear(self.turn_id);
            }
        }
    }

    async fn tick(&mut self) {
        if self.disabled
            || self.phase == Phase::Stopped
            || self.backoff.is_some_and(|t| t > Instant::now())
        {
            return;
        }
        if self.message.is_some()
            && self.anchor_at.elapsed() >= REANCHOR
            && self
                .shared
                .store
                .activity_needs_anchor(self.turn_id)
                .unwrap_or(false)
        {
            let message = self.message.expect("checked receipt");
            if !delete(&self.shared.telegram, self.key.chat_id, message).await {
                // No replacement after uncertain deletion; avoid duplicate anchors.
                self.disabled = true;
                return;
            }
            self.message = None;
        }
        let text = text(&self.shared.config.telegram, self.phase, self.frame);
        self.frame = (self.frame + 1) % 3;
        if self.message.is_some() && self.last_text == text {
            return;
        }
        let result = if let Some(message) = self.message {
            tokio::time::timeout(
                IO_DEADLINE,
                self.shared
                    .telegram
                    .edit_message_text(EditMessageText::html(
                        self.key.chat_id,
                        message,
                        text.clone(),
                    )),
            )
            .await
        } else {
            if self
                .shared
                .store
                .activity_intent(self.turn_id, self.key)
                .is_err()
            {
                self.disabled = true;
                return;
            }
            tokio::time::timeout(
                IO_DEADLINE,
                self.shared.telegram.send_message(SendMessage::html(
                    self.key.chat_id,
                    Some(self.key.thread_id).filter(|id| *id != 0),
                    text.clone(),
                )),
            )
            .await
        };
        match result {
            Ok(Ok(message)) => {
                if message.message_id <= 0
                    || message.chat.id != self.key.chat_id
                    || message.message_thread_id.unwrap_or(0) != self.key.thread_id
                {
                    self.disabled = true;
                    return;
                }
                if self.message.is_none() {
                    self.message = Some(message.message_id);
                    self.anchor_at = Instant::now();
                    if self
                        .shared
                        .store
                        .activity_receipt(self.turn_id, message.message_id)
                        .is_err()
                    {
                        self.disabled = true;
                    }
                }
                self.last_text = text;
            }
            Ok(Err(error)) if super::support::is_message_not_modified(&error) => {
                self.last_text = text;
            }
            Ok(Err(error)) => {
                if let Some(seconds) = super::support::telegram_retry_after(&error) {
                    self.backoff = Some(
                        Instant::now() + Duration::from_secs(seconds.saturating_add(1).min(3600)),
                    );
                } else {
                    // Unknown send outcome must never cause another send.
                    self.disabled = true;
                }
            }
            Err(_) => {
                self.disabled = true;
            }
        }
    }
}

fn text(config: &crate::config::TelegramConfig, phase: Phase, frame: usize) -> String {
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
        Phase::Preparing => "подготовка материалов".to_string(),
        Phase::Voice => "обработка аудио".to_string(),
        Phase::Running => format!("работаю{}", ".".repeat(frame % 3 + 1)),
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
    fn running_frames_and_static_wait_are_honest_and_bounded() {
        let config =
            toml::from_str::<crate::config::TelegramConfig>("bot_token='synthetic'").unwrap();
        assert!(!config.activity_indicator);
        let frames: Vec<_> = (0..3).map(|i| text(&config, Phase::Running, i)).collect();
        assert_ne!(frames[0], frames[1]);
        assert!(
            frames
                .iter()
                .all(|s| s.contains("Codex · этот хост") && !s.contains("Cloud"))
        );
        assert_eq!(
            text(&config, Phase::Waiting, 0),
            text(&config, Phase::Waiting, 2)
        );
        assert!(!text(&config, Phase::Preparing, 0).contains("работаю"));
        assert!(TICK >= Duration::from_secs(4));
        assert!(REANCHOR >= TICK * 3);
    }
    fn delivered(id: i64) -> (u16, serde_json::Value) {
        (
            200,
            serde_json::json!({"ok":true,"result":{"message_id":id,"chat":{"id":1,"type":"private"},"message_thread_id":2}}),
        )
    }
    fn deleted() -> (u16, serde_json::Value) {
        (200, serde_json::json!({"ok":true,"result":true}))
    }
    async fn fixture(
        mut replies: Vec<(u16, serde_json::Value)>,
    ) -> (
        Activity,
        tempfile::TempDir,
        std::thread::JoinHandle<Vec<(String, serde_json::Value)>>,
    ) {
        replies.insert(0,(200,serde_json::json!({"ok":true,"result":{"id":123,"is_bot":true,"first_name":"Fixture"}})));
        let (api, server) = crate::telegram::tests::serve_api(replies);
        let dir = tempfile::tempdir().unwrap();
        let config: Config = toml::from_str(&format!("db_path='{}'\n[telegram]\nbot_token='synthetic'\napi_base='{api}'\nactivity_indicator=true\n[codex]\ndefault_cwd='{}'\n",dir.path().join("db").display(),dir.path().display())).unwrap();
        let app = App::bootstrap(config).await.unwrap();
        (
            Activity {
                shared: app.shared,
                key: SessionKey {
                    chat_id: 1,
                    thread_id: 2,
                },
                turn_id: 71,
                message: None,
                phase: Phase::Running,
                frame: 0,
                last_text: String::new(),
                anchor_at: Instant::now(),
                backoff: None,
                disabled: false,
            },
            dir,
            server,
        )
    }

    #[tokio::test]
    async fn silent_running_ticks_waiting_is_static_and_cleanup_is_durable() {
        let (mut a, _dir, server) =
            fixture(vec![delivered(11), delivered(11), delivered(11), deleted()]).await;
        a.tick().await;
        assert_eq!(
            a.shared.store.activity_messages().unwrap(),
            vec![(71, 1, Some(11))]
        );
        a.tick().await;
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
            vec![
                "getMe",
                "sendMessage",
                "editMessageText",
                "editMessageText",
                "deleteMessage"
            ]
        );
        assert_ne!(calls[1].1["text"], calls[2].1["text"]);
        assert!(calls[3].1["text"].as_str().unwrap().contains("жду"));
    }

    #[tokio::test]
    async fn anchor_replacement_is_debounced_and_preserves_other_topics() {
        let (mut a, _dir, server) = fixture(vec![
            delivered(11),
            delivered(11),
            deleted(),
            delivered(12),
            deleted(),
        ])
        .await;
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
        assert!(calls[3].0.contains("/deleteMessage "));
        assert_eq!(calls[4].1["message_thread_id"], 2);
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
        assert!(a.phase == Phase::Stopped);
        assert_eq!(
            a.shared.store.activity_messages().unwrap(),
            vec![(71, 1, Some(11))]
        );
        assert_eq!(server.join().unwrap().len(), 4);
    }
}
