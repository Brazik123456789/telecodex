use std::{
    collections::{HashMap, VecDeque},
    error::Error,
    fmt,
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use reqwest::StatusCode;
use reqwest::multipart::{Form, Part};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::sync::Notify;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub(crate) struct PrivateOutputScope {
    pub proof: crate::shared_private::Output,
    pub current: Arc<dyn Fn() -> Result<bool> + Send + Sync>,
}

tokio::task_local! {
    pub(crate) static SHARED_PRIVATE_OUTPUT: Option<PrivateOutputScope>;
}

pub(crate) fn scoped_private_output() -> Option<crate::shared_private::Output> {
    SHARED_PRIVATE_OUTPUT
        .try_with(|scope| scope.as_ref().map(|s| s.proof.clone()))
        .ok()
        .flatten()
}

pub(crate) fn private_output_is_current() -> Result<bool> {
    SHARED_PRIVATE_OUTPUT
        .try_with(|scope| match scope {
            Some(value) => (value.current)(),
            None => Ok(true),
        })
        .unwrap_or(Ok(true))
}

pub(crate) fn spawn_with_private_output<F>(future: F) -> tokio::task::JoinHandle<F::Output>
where
    F: std::future::Future + Send + 'static,
    F::Output: Send + 'static,
{
    match SHARED_PRIVATE_OUTPUT.try_with(Clone::clone).ok().flatten() {
        Some(scope) => tokio::spawn(SHARED_PRIVATE_OUTPUT.scope(Some(scope), future)),
        None => tokio::spawn(future),
    }
}

fn private_payload<T: Serialize + ?Sized>(
    method: &str,
    payload: &T,
) -> Result<Option<serde_json::Value>> {
    let Some(proof) = scoped_private_output() else {
        return Ok(None);
    };
    if !matches!(
        method,
        "sendMessage"
            | "sendMessageDraft"
            | "sendChatAction"
            | "editMessageText"
            | "deleteMessage"
            | "answerCallbackQuery"
            | "brazikaiDeliveryReceipt"
    ) {
        return Ok(None);
    }
    anyhow::ensure!(private_output_is_current()?, "private output grant revoked");
    let mut body = serde_json::to_value(payload)?;
    let key = proof.input.validate()?;
    let literal = if method == "brazikaiDeliveryReceipt" {
        &body["brazikai_delivery"]
    } else {
        &body
    };
    if method != "answerCallbackQuery" {
        anyhow::ensure!(
            literal["chat_id"].as_i64() == Some(key.chat_id),
            "private output chat mismatch"
        );
    }
    if matches!(
        method,
        "sendMessage" | "sendMessageDraft" | "sendChatAction" | "brazikaiDeliveryReceipt"
    ) {
        anyhow::ensure!(
            literal["message_thread_id"].as_i64().unwrap_or(0) == key.thread_id,
            "private output topic mismatch"
        );
    }
    body.as_object_mut()
        .context("private output payload is not object")?
        .insert(
            "brazikai_shared_private_output".into(),
            serde_json::to_value(proof)?,
        );
    Ok(Some(body))
}

#[derive(Clone)]
pub struct TelegramClient {
    http: reqwest::Client,
    token: String,
    api_base: String,
    outbound: Arc<OutboundRateLimiter>,
    activity_send_v1: Arc<AtomicBool>,
    delivery_v1: Arc<AtomicBool>,
}

const TELEGRAM_REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
const TELEGRAM_GET_UPDATES_GRACE: Duration = Duration::from_secs(15);
const TELEGRAM_DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(60);
const TELEGRAM_UPLOAD_TIMEOUT: Duration = Duration::from_secs(120);
pub const TELEGRAM_GROUP_OUTBOUND_INTERVAL_MS: u64 = 3_500;
pub const TELEGRAM_PRIVATE_OUTBOUND_INTERVAL_MS: u64 = 1_000;
const TELEGRAM_GLOBAL_OUTBOUND_INTERVAL_MS: u64 = 40;

pub(crate) const ACTIVITY_HTTP_DEADLINE: Duration = Duration::from_secs(6);
const ACTIVITY_QUEUE_DEADLINE: Duration = Duration::from_secs(30);

#[derive(Debug)]
pub(crate) enum ActivityOutboundError {
    /// Positively pre-HTTP local wait/cancellation; any issued proof still needs aborting.
    Deferred(ActivityDeferral),
    /// Fatal pre-HTTP prepare/protocol/storage failure; never automatically retry.
    NotDispatched(anyhow::Error),
    /// An HTTP write was attempted: unknown unless an explicit rejection proves otherwise.
    Dispatched(anyhow::Error),
}

/// Produced only from the actual response to one scoped edit probe, never error text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ActivityPresence {
    Present,
    Absent,
    Unknown,
}

pub(crate) const ACTIVITY_WORKING_HTML: &str =
    r#"<tg-emoji emoji-id="5240044552785515211">💬</tg-emoji>"#;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ActivityDeferral {
    QueueTimeout,
    Cancelled,
}

#[derive(Clone, Copy)]
struct ActivityRequestBudget {
    queue: Duration,
    http: Duration,
}
impl ActivityRequestBudget {
    const DEFAULT: Self = Self {
        queue: ACTIVITY_QUEUE_DEADLINE,
        http: ACTIVITY_HTTP_DEADLINE,
    };
}

impl TelegramClient {
    pub fn new(token: String, api_base: String) -> Self {
        Self {
            http: reqwest::Client::new(),
            token,
            api_base: api_base.trim_end_matches('/').to_string(),
            outbound: Arc::new(OutboundRateLimiter::default()),
            activity_send_v1: Arc::new(AtomicBool::new(false)),
            delivery_v1: Arc::new(AtomicBool::new(false)),
        }
    }

    pub async fn conversation_result(&self, result: &serde_json::Value) -> Result<()> {
        let accepted: bool = self
            .post("brazikaiConversationResult", Some(result))
            .await?;
        anyhow::ensure!(accepted, "broker did not accept conversation result");
        Ok(())
    }

    pub async fn get_me(&self) -> Result<User> {
        self.post::<(), User>("getMe", None).await
    }

    /// Optional broker extension; an old broker's unknown-method rejection is fatal.
    pub async fn require_question_protocol(&self) -> Result<()> {
        let capability: serde_json::Value = self
            .post::<(), serde_json::Value>("brazikaiQuestionCapabilities", None)
            .await?;
        if capability.get("protocol").and_then(|v| v.as_str()) != Some("brazikai-question")
            || capability.get("schema").and_then(|v| v.as_u64()) != Some(2)
            || capability
                .get("outbound_receipts")
                .and_then(|v| v.as_bool())
                != Some(true)
            || capability
                .get("qualified_replies")
                .and_then(|v| v.as_bool())
                != Some(true)
        {
            bail!("broker does not support question protocol v2");
        }
        Ok(())
    }

    pub async fn require_delivery_protocol(&self) -> Result<()> {
        self.delivery_v1.store(false, Ordering::SeqCst);
        let cap: serde_json::Value = self
            .post::<(), serde_json::Value>("brazikaiDeliveryCapabilities", None)
            .await?;
        anyhow::ensure!(
            cap.get("protocol").and_then(|v| v.as_str()) == Some("brazikai-delivery")
                && cap.get("schema").and_then(|v| v.as_u64()) == Some(1)
                && ["operation_receipts", "receipt_lookup", "file_uploads"]
                    .iter()
                    .all(|k| cap.get(k).and_then(|v| v.as_bool()) == Some(true)),
            "broker does not support output delivery v1"
        );
        self.delivery_v1.store(true, Ordering::SeqCst);
        Ok(())
    }

    /// One read-only reconciliation after a lost response. Absent is not proof
    /// of no Telegram write and never authorizes another send.
    async fn lookup_delivery_receipt(
        &self,
        proof: &crate::delivery::DeliveryProof,
    ) -> Result<Message> {
        let value: serde_json::Value = self
            .post(
                "brazikaiDeliveryReceipt",
                Some(&serde_json::json!({"brazikai_delivery":proof})),
            )
            .await?;
        anyhow::ensure!(
            value.get("schema").and_then(|v| v.as_u64()) == Some(1)
                && value.get("op_id").and_then(|v| v.as_str()) == Some(&proof.op_id)
                && value.get("state").and_then(|v| v.as_str()) == Some("known"),
            "output receipt remains unknown"
        );
        Ok(serde_json::from_value(
            value
                .get("message")
                .cloned()
                .context("output receipt missing message")?,
        )?)
    }

    pub async fn deliver_artifact(
        &self,
        proof: &crate::delivery::DeliveryProof,
        file: std::fs::File,
        qualified: bool,
    ) -> Result<Message> {
        use sha2::{Digest, Sha256};
        let manifest = proof
            .file_manifest
            .as_ref()
            .context("missing output file manifest")?;
        anyhow::ensure!(
            proof.payload_sha256
                == crate::activity_send::payload_sha256(
                    &manifest.payload(proof.chat_id, proof.message_thread_id)
                )?,
            "output file descriptor changed after intent"
        );
        let bytes = crate::delivery::read_file(file, manifest.size)?;
        anyhow::ensure!(
            bytes.len() as u64 == manifest.size
                && format!("{:x}", Sha256::digest(&bytes)) == manifest.sha256,
            "output file changed after intent"
        );
        let mut form = Form::new().text("chat_id", proof.chat_id.to_string()).part(
            manifest.field.clone(),
            Part::bytes(bytes).file_name(manifest.filename.clone()),
        );
        if proof.message_thread_id > 0 {
            form = form.text("message_thread_id", proof.message_thread_id.to_string());
        }
        if qualified {
            anyhow::ensure!(
                !proof.provider_thread_id.is_empty() && !proof.provider_turn_id.is_empty(),
                "qualified output requires genuine provider identity"
            );
            anyhow::ensure!(
                self.delivery_v1.load(Ordering::SeqCst),
                "output delivery protocol not negotiated"
            );
            form = form.text("brazikai_delivery", serde_json::to_string(proof)?);
        }
        if let Some(output) = scoped_private_output() {
            let key = output.input.validate()?;
            anyhow::ensure!(
                key.chat_id == proof.chat_id && key.thread_id == proof.message_thread_id,
                "private upload address mismatch"
            );
            form = form.text(
                "brazikai_shared_private_output",
                serde_json::to_string(&output)?,
            );
        }
        self.outbound.wait(proof.chat_id).await;
        anyhow::ensure!(private_output_is_current()?, "private output grant revoked");
        let url = format!("{}/bot{}/{}", self.api_base, self.token, proof.method);
        let result = async {
            let response = self
                .http
                .post(url)
                .multipart(form)
                .timeout(TELEGRAM_UPLOAD_TIMEOUT)
                .send()
                .await
                .map_err(reqwest::Error::without_url)?;
            anyhow::ensure!(response.status().is_success(), "output upload HTTP failure");
            let body = response.text().await.map_err(reqwest::Error::without_url)?;
            let response: ApiResponse<Message> = serde_json::from_str(&body)
                .map_err(|_| anyhow::anyhow!("telegram {} JSON decode failed", proof.method))?;
            anyhow::ensure!(response.ok, "output upload rejected");
            response.result.context("output upload missing receipt")
        }
        .await;
        match result {
            Ok(message) => Ok(message),
            Err(error) if qualified => self.lookup_delivery_receipt(proof).await.or(Err(error)),
            Err(error) => Err(error),
        }
    }

    pub async fn unqualified_output(
        &self,
        method: &str,
        chat: i64,
        public: &serde_json::Value,
    ) -> Result<Message> {
        self.post_outbound(chat, method, Some(public)).await
    }

    pub async fn deliver_output(
        &self,
        proof: &crate::delivery::DeliveryProof,
        public: &serde_json::Value,
        qualified: bool,
    ) -> Result<Message> {
        anyhow::ensure!(
            proof.payload_sha256 == crate::activity_send::payload_sha256(public)?,
            "output payload changed after intent"
        );
        let mut body = public.clone();
        if qualified {
            anyhow::ensure!(
                !proof.provider_thread_id.is_empty() && !proof.provider_turn_id.is_empty(),
                "qualified output requires genuine provider identity"
            );
            anyhow::ensure!(
                self.delivery_v1.load(Ordering::SeqCst),
                "output delivery protocol not negotiated"
            );
            body.as_object_mut()
                .context("output payload is not object")?
                .insert("brazikai_delivery".into(), serde_json::to_value(proof)?);
        }
        let result = self
            .post_outbound(proof.chat_id, &proof.method, Some(&body))
            .await;
        match result {
            Ok(message) => Ok(message),
            Err(error) if qualified => match self.lookup_delivery_receipt(proof).await {
                Ok(message) => Ok(message),
                Err(_) => Err(error),
            },
            Err(error) => Err(error),
        }
    }

    pub async fn require_activity_send_protocol(&self) -> Result<()> {
        self.activity_send_v1.store(false, Ordering::SeqCst);
        let cap: serde_json::Value = self
            .post::<(), serde_json::Value>("brazikaiActivityCapabilities", None)
            .await?;
        anyhow::ensure!(
            cap.get("protocol").and_then(|v| v.as_str()) == Some("brazikai-activity")
                && cap.get("schema").and_then(|v| v.as_u64()) == Some(1)
                && ["activity_send_v1", "native_op_proof", "cosmetic_ledger"]
                    .iter()
                    .all(|key| cap.get(key).and_then(|v| v.as_bool()) == Some(true)),
            "broker does not support qualified activity send v1"
        );
        self.activity_send_v1.store(true, Ordering::SeqCst);
        Ok(())
    }
    pub async fn require_question_retention(
        &self,
        issuer: &crate::question_retention::Issuer,
    ) -> Result<()> {
        let value: serde_json::Value = self
            .post::<(), serde_json::Value>("brazikaiQuestionCapabilities", None)
            .await?;
        let expected = serde_json::json!({"schema":1,"staged_enqueue":true,"control_validity":1,"qualified_shim_recheck":true,"issuer":issuer});
        if value.get("question_retention") != Some(&expected) {
            bail!("broker does not support pinned question retention protocol v1");
        }
        Ok(())
    }
    pub async fn question_retention<T: Serialize, R: serde::de::DeserializeOwned>(
        &self,
        request: &T,
    ) -> Result<R> {
        self.post("brazikaiQuestionRetentionProof", Some(request))
            .await
    }

    pub async fn get_updates(&self, offset: Option<i64>, timeout: u32) -> Result<Vec<Update>> {
        #[derive(Serialize)]
        struct Payload {
            offset: Option<i64>,
            timeout: u32,
            allowed_updates: Vec<&'static str>,
        }

        self.post_with_timeout(
            "getUpdates",
            Some(&Payload {
                offset,
                timeout,
                allowed_updates: vec!["message", "callback_query"],
            }),
            Duration::from_secs(timeout as u64).saturating_add(TELEGRAM_GET_UPDATES_GRACE),
        )
        .await
    }

    pub async fn set_my_commands(&self, commands: &[BotCommand]) -> Result<()> {
        #[derive(Serialize)]
        struct Payload<'a> {
            commands: &'a [BotCommand],
        }

        let _: bool = self
            .post("setMyCommands", Some(&Payload { commands }))
            .await?;
        Ok(())
    }

    pub async fn dialog_result(&self, response: &serde_json::Value) -> Result<()> {
        let accepted: bool = self.post("brazikaiDialogResult", Some(response)).await?;
        anyhow::ensure!(accepted, "broker rejected dialog result");
        Ok(())
    }

    pub async fn shared_private_result(&self, response: &serde_json::Value) -> Result<()> {
        let accepted: bool = self
            .post("brazikaiSharedPrivateResult", Some(response))
            .await?;
        anyhow::ensure!(
            accepted,
            "broker did not acknowledge private control result"
        );
        Ok(())
    }

    pub async fn group_result(&self, response: &serde_json::Value) -> Result<()> {
        let _: bool = self.post("brazikaiGroupResult", Some(response)).await?;
        Ok(())
    }

    pub async fn send_message(&self, request: SendMessage) -> Result<Message> {
        let chat_id = request.chat_id;
        self.post_outbound(chat_id, "sendMessage", Some(&request))
            .await
    }

    /// Open Telegram's reply composer while retaining the same delivery limits.
    pub async fn send_force_reply(&self, message: SendMessage) -> Result<Message> {
        if message.reply_markup.is_some() {
            bail!("ForceReply cannot be combined with an inline keyboard");
        }
        #[derive(Serialize)]
        struct ForceReply {
            force_reply: bool,
            input_field_placeholder: &'static str,
        }
        #[derive(Serialize)]
        struct Request<'a> {
            #[serde(flatten)]
            message: &'a SendMessage,
            reply_markup: ForceReply,
        }
        self.post_outbound(
            message.chat_id,
            "sendMessage",
            Some(&Request {
                message: &message,
                reply_markup: ForceReply {
                    force_reply: true,
                    input_field_placeholder: "Your answer",
                },
            }),
        )
        .await
    }

    pub async fn send_chat_action(
        &self,
        chat_id: i64,
        message_thread_id: Option<i64>,
        action: ChatAction,
    ) -> Result<bool> {
        #[derive(Serialize)]
        struct Payload<'a> {
            chat_id: i64,
            message_thread_id: Option<i64>,
            action: &'a str,
        }

        self.post(
            "sendChatAction",
            Some(&Payload {
                chat_id,
                message_thread_id,
                action: action.as_str(),
            }),
        )
        .await
    }

    pub async fn delete_message(&self, chat_id: i64, message_id: i64) -> Result<bool> {
        #[derive(Serialize)]
        struct Payload {
            chat_id: i64,
            message_id: i64,
        }
        self.post_outbound(
            chat_id,
            "deleteMessage",
            Some(&Payload {
                chat_id,
                message_id,
            }),
        )
        .await
    }

    pub async fn edit_message_text(&self, request: EditMessageText) -> Result<Message> {
        let chat_id = request.chat_id;
        self.post_outbound(chat_id, "editMessageText", Some(&request))
            .await
    }

    pub async fn answer_callback_query(&self, callback_query_id: &str) -> Result<bool> {
        #[derive(Serialize)]
        struct Payload<'a> {
            callback_query_id: &'a str,
        }

        self.post("answerCallbackQuery", Some(&Payload { callback_query_id }))
            .await
    }

    pub async fn create_forum_topic(&self, chat_id: i64, name: &str) -> Result<ForumTopic> {
        #[derive(Serialize)]
        struct Payload<'a> {
            chat_id: i64,
            name: &'a str,
        }

        self.post_outbound(
            chat_id,
            "createForumTopic",
            Some(&Payload { chat_id, name }),
        )
        .await
    }

    pub async fn close_forum_topic(&self, chat_id: i64, message_thread_id: i64) -> Result<bool> {
        #[derive(Serialize)]
        struct Payload {
            chat_id: i64,
            message_thread_id: i64,
        }

        self.post_outbound(
            chat_id,
            "closeForumTopic",
            Some(&Payload {
                chat_id,
                message_thread_id,
            }),
        )
        .await
    }

    pub async fn delete_forum_topic(&self, chat_id: i64, message_thread_id: i64) -> Result<bool> {
        #[derive(Serialize)]
        struct Payload {
            chat_id: i64,
            message_thread_id: i64,
        }

        self.post_outbound(
            chat_id,
            "deleteForumTopic",
            Some(&Payload {
                chat_id,
                message_thread_id,
            }),
        )
        .await
    }

    pub async fn edit_forum_topic(
        &self,
        chat_id: i64,
        message_thread_id: i64,
        name: &str,
    ) -> Result<bool> {
        #[derive(Serialize)]
        struct Payload<'a> {
            chat_id: i64,
            message_thread_id: i64,
            name: &'a str,
        }

        self.post_outbound(
            chat_id,
            "editForumTopic",
            Some(&Payload {
                chat_id,
                message_thread_id,
                name,
            }),
        )
        .await
    }

    /// Fetch Telegram's current catalog of custom emoji allowed for topic icons.
    pub async fn get_forum_topic_icon_stickers(&self) -> Result<Vec<TopicIconSticker>> {
        self.post::<(), Vec<TopicIconSticker>>("getForumTopicIconStickers", None)
            .await
    }

    /// Set a topic's custom emoji icon without changing its name.
    ///
    /// An empty ID removes the custom icon. Telegram does not support changing the
    /// General topic icon or restoring a topic's original default bubble color.
    pub async fn edit_forum_topic_icon(
        &self,
        chat_id: i64,
        message_thread_id: i64,
        icon_custom_emoji_id: &str,
    ) -> Result<bool> {
        #[derive(Serialize)]
        struct Payload<'a> {
            chat_id: i64,
            message_thread_id: i64,
            icon_custom_emoji_id: &'a str,
        }
        self.post_outbound(
            chat_id,
            "editForumTopic",
            Some(&Payload {
                chat_id,
                message_thread_id,
                icon_custom_emoji_id,
            }),
        )
        .await
    }

    pub async fn send_message_draft(&self, request: SendMessageDraft) -> Result<bool> {
        let chat_id = request.chat_id;
        self.post_outbound(chat_id, "sendMessageDraft", Some(&request))
            .await
    }

    pub async fn get_file(&self, file_id: &str) -> Result<File> {
        #[derive(Serialize)]
        struct Payload<'a> {
            file_id: &'a str,
        }

        self.post("getFile", Some(&Payload { file_id })).await
    }

    pub async fn download_file(&self, file_path: &str) -> Result<Vec<u8>> {
        let url = format!("{}/file/bot{}/{}", self.api_base, self.token, file_path);
        let response = self
            .http
            .get(url)
            .timeout(TELEGRAM_DOWNLOAD_TIMEOUT)
            .send()
            .await
            .map_err(reqwest::Error::without_url)
            .context("telegram getFile download failed")?;
        let status = response.status();
        if !status.is_success() {
            bail!("telegram file download failed with status {status}");
        }
        Ok(response
            .bytes()
            .await
            .map_err(reqwest::Error::without_url)?
            .to_vec())
    }

    async fn post<T, R>(&self, method: &str, payload: Option<&T>) -> Result<R>
    where
        T: Serialize + ?Sized,
        R: DeserializeOwned,
    {
        self.post_with_timeout(method, payload, TELEGRAM_REQUEST_TIMEOUT)
            .await
    }

    pub(crate) async fn send_activity_message(
        &self,
        request: SendMessage,
        cancel: &CancellationToken,
        before_write: impl FnOnce(&mut SendMessage) -> Result<()>,
    ) -> std::result::Result<Message, ActivityOutboundError> {
        let chat = request.chat_id;
        let topic = request.message_thread_id;
        self.post_activity(
            chat,
            "sendMessage",
            request,
            cancel,
            move |request| {
                before_write(request)?;
                anyhow::ensure!(
                    request.chat_id == chat && request.message_thread_id == topic,
                    "activity scope changed before HTTP"
                );
                Ok(())
            },
            ActivityRequestBudget::DEFAULT,
        )
        .await
    }

    pub(crate) async fn send_qualified_activity_message(
        &self,
        request: SendMessage,
        cancel: &CancellationToken,
        before_write: impl FnOnce(&mut SendMessage) -> Result<crate::activity_send::ActivitySendProof>,
    ) -> std::result::Result<Message, ActivityOutboundError> {
        if !self.activity_send_v1.load(Ordering::SeqCst) {
            return Err(ActivityOutboundError::NotDispatched(anyhow::anyhow!(
                "activity send protocol not negotiated"
            )));
        }
        #[derive(Serialize)]
        struct QualifiedSend {
            #[serde(flatten)]
            message: SendMessage,
            #[serde(skip_serializing_if = "Option::is_none")]
            brazikai_activity: Option<crate::activity_send::ActivitySendProof>,
        }
        let chat = request.chat_id;
        let topic = request.message_thread_id;
        self.post_activity(
            chat,
            "sendMessage",
            QualifiedSend {
                message: request,
                brazikai_activity: None,
            },
            cancel,
            move |body| {
                let proof = before_write(&mut body.message)?;
                anyhow::ensure!(
                    body.message.chat_id == chat
                        && body.message.message_thread_id == topic
                        && proof.schema == 1
                        && proof.payload_sha256
                            == crate::activity_send::payload_sha256(&body.message)?,
                    "activity send scope or payload changed after intent"
                );
                body.brazikai_activity = Some(proof);
                Ok(())
            },
            ActivityRequestBudget::DEFAULT,
        )
        .await
    }

    pub(crate) async fn edit_activity_message(
        &self,
        request: EditMessageText,
        cancel: &CancellationToken,
        before_write: impl FnOnce(&mut EditMessageText) -> Result<()>,
    ) -> std::result::Result<Message, ActivityOutboundError> {
        let chat = request.chat_id;
        let message = request.message_id;
        self.post_activity(
            chat,
            "editMessageText",
            request,
            cancel,
            move |request| {
                before_write(request)?;
                anyhow::ensure!(
                    request.chat_id == chat && request.message_id == message,
                    "activity receipt changed before HTTP"
                );
                Ok(())
            },
            ActivityRequestBudget::DEFAULT,
        )
        .await
    }

    /// One bounded positive probe of an already acknowledged activity message.
    /// A generic anyhow/TelegramError never supplies presence evidence.
    pub(crate) async fn probe_activity_message(
        &self,
        mut request: EditMessageText,
        topic_id: i64,
        cancel: &CancellationToken,
        before_write: impl FnOnce(&mut EditMessageText) -> Result<()>,
    ) -> ActivityPresence {
        let chat = request.chat_id;
        let message = request.message_id;
        if chat == 0 || message <= 0 || topic_id < 0 {
            return ActivityPresence::Unknown;
        }
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return ActivityPresence::Unknown,
            ready = tokio::time::timeout(ACTIVITY_QUEUE_DEADLINE,self.outbound.wait(chat)) => {
                if ready.is_err() { return ActivityPresence::Unknown; }
            }
        }
        if cancel.is_cancelled()
            || before_write(&mut request).is_err()
            || request.chat_id != chat
            || request.message_id != message
            || request.parse_mode != "HTML"
            || cancel.is_cancelled()
        {
            return ActivityPresence::Unknown;
        }
        let payload = match private_payload("editMessageText", &request) {
            Ok(Some(payload)) => payload,
            Ok(None) => match serde_json::to_value(&request) {
                Ok(payload) => payload,
                Err(_) => return ActivityPresence::Unknown,
            },
            Err(_) => return ActivityPresence::Unknown,
        };
        let response = self
            .http
            .post(format!(
                "{}/bot{}/editMessageText",
                self.api_base, self.token
            ))
            .json(&payload)
            .timeout(ACTIVITY_HTTP_DEADLINE)
            .send()
            .await;
        let Ok(response) = response else {
            return ActivityPresence::Unknown;
        };
        let status = response.status();
        let Ok(body) = response.text().await else {
            return ActivityPresence::Unknown;
        };
        // Keep malformed or reflected private data out of diagnostic error chains.
        let Ok(value) = serde_json::from_str::<serde_json::Value>(&body) else {
            return ActivityPresence::Unknown;
        };
        // A probe never turns a rate rejection into presence evidence, but its
        // actual typed response must pace all outbound traffic just like post_activity.
        if status == StatusCode::TOO_MANY_REQUESTS && value["ok"] == false {
            if let Some(retry_after) = value
                .get("parameters")
                .and_then(|v| serde_json::from_value::<ResponseParameters>(v.clone()).ok())
                .and_then(|parameters| parameters.retry_after)
            {
                self.outbound.backoff(chat, retry_after).await;
            }
        }
        classify_activity_presence(status, &value, &request, topic_id)
    }

    /// Scope is created by the activity owner before cancellation/mutex wait.
    pub(crate) fn begin_activity_cleanup(&self, chat_id: i64) -> ActivityCleanupLease {
        self.outbound.cleanup_lease(chat_id, ACTIVITY_HTTP_DEADLINE)
    }

    pub(crate) async fn delete_activity_anchor(
        &self,
        chat_id: i64,
        message_id: i64,
        cancel: &CancellationToken,
    ) -> std::result::Result<bool, ActivityOutboundError> {
        self.post_activity(
            chat_id,
            "deleteMessage",
            serde_json::json!({"chat_id": chat_id, "message_id": message_id}),
            cancel,
            |_| Ok(()),
            ActivityRequestBudget::DEFAULT,
        )
        .await
    }

    pub(crate) async fn delete_activity_cleanup(
        &self,
        lease: &ActivityCleanupLease,
        message_id: i64,
    ) -> std::result::Result<bool, ActivityOutboundError> {
        self.post_cleanup(
            lease,
            "deleteMessage",
            &serde_json::json!({
                "chat_id": lease.chat_id, "message_id": message_id,
            }),
        )
        .await
    }

    pub(crate) async fn edit_activity_cleanup(
        &self,
        lease: &ActivityCleanupLease,
        message_id: i64,
        text: String,
    ) -> std::result::Result<Message, ActivityOutboundError> {
        self.post_cleanup(
            lease,
            "editMessageText",
            &EditMessageText::html(lease.chat_id, message_id, text),
        )
        .await
    }

    async fn post_cleanup<T, R>(
        &self,
        lease: &ActivityCleanupLease,
        method: &str,
        payload: &T,
    ) -> std::result::Result<R, ActivityOutboundError>
    where
        T: Serialize + ?Sized,
        R: DeserializeOwned,
    {
        if !Arc::ptr_eq(&self.outbound, &lease.outbound)
            || !self.outbound.wait_for(lease.chat_id, Some(lease.id)).await
        {
            return Err(ActivityOutboundError::NotDispatched(anyhow::anyhow!(
                "activity cleanup lease expired or foreign"
            )));
        }
        let remaining = lease.deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(ActivityOutboundError::NotDispatched(anyhow::anyhow!(
                "activity cleanup deadline before HTTP"
            )));
        }
        // One attempt. The lease deadline includes the pre-HTTP wait and receipt.
        let result = match tokio::time::timeout(
            remaining,
            self.post_with_timeout(method, Some(payload), remaining),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => Err(anyhow::anyhow!(
                "activity cleanup HTTP/receipt deadline exceeded"
            )),
        };
        if let Err(error) = &result {
            self.outbound.note_retry_after(lease.chat_id, error).await;
        }
        result.map_err(ActivityOutboundError::Dispatched)
    }

    async fn post_activity<T, R>(
        &self,
        chat_id: i64,
        method: &str,
        mut payload: T,
        cancel: &CancellationToken,
        before_write: impl FnOnce(&mut T) -> Result<()>,
        budget: ActivityRequestBudget,
    ) -> std::result::Result<R, ActivityOutboundError>
    where
        T: Serialize,
        R: DeserializeOwned,
    {
        // Waiting for our existing local limiter is positively before any HTTP write.
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(ActivityOutboundError::Deferred(ActivityDeferral::Cancelled)),
            ready = tokio::time::timeout(budget.queue, self.outbound.wait(chat_id)) => {
                if ready.is_err() { return Err(ActivityOutboundError::Deferred(ActivityDeferral::QueueTimeout)); }
            }
        }
        if cancel.is_cancelled() {
            return Err(ActivityOutboundError::Deferred(ActivityDeferral::Cancelled));
        }
        before_write(&mut payload).map_err(ActivityOutboundError::NotDispatched)?;
        if cancel.is_cancelled() {
            return Err(ActivityOutboundError::Deferred(ActivityDeferral::Cancelled));
        }
        // Do not cancel or replay a request after this boundary. Receipt/transport errors are uncertain.
        let result = match tokio::time::timeout(
            budget.http,
            self.post_with_timeout(method, Some(&payload), budget.http),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => Err(anyhow::anyhow!("activity HTTP/receipt deadline exceeded")),
        };
        if let Err(error) = &result {
            self.outbound.note_retry_after(chat_id, error).await;
        }
        result.map_err(ActivityOutboundError::Dispatched)
    }

    async fn post_outbound<T, R>(
        &self,
        chat_id: i64,
        method: &str,
        payload: Option<&T>,
    ) -> Result<R>
    where
        T: Serialize + ?Sized,
        R: DeserializeOwned,
    {
        self.outbound.wait(chat_id).await;
        let result = self.post(method, payload).await;
        if let Err(error) = &result {
            self.outbound.note_retry_after(chat_id, error).await;
        }
        result
    }

    async fn post_with_timeout<T, R>(
        &self,
        method: &str,
        payload: Option<&T>,
        timeout: Duration,
    ) -> Result<R>
    where
        T: Serialize + ?Sized,
        R: DeserializeOwned,
    {
        let url = format!("{}/bot{}/{}", self.api_base, self.token, method);
        let mut request = self.http.post(url);
        if let Some(payload) = payload {
            request = match private_payload(method, payload)? {
                Some(scoped) => request.json(&scoped),
                None => request.json(payload),
            };
        }
        request = request.timeout(timeout);

        let response = request
            .send()
            .await
            .map_err(reqwest::Error::without_url)
            .with_context(|| format!("telegram {method} request failed"))?;
        let status = response.status();
        let body = response
            .text()
            .await
            .map_err(reqwest::Error::without_url)
            .with_context(|| format!("telegram {method} response body failed"))?;

        if !status.is_success() {
            let parsed = serde_json::from_str::<ApiResponse<R>>(&body).ok();
            if let Some(parsed) = parsed {
                if let Some(parameters) = parsed.parameters {
                    return Err(TelegramError {
                        status,
                        description: parsed
                            .description
                            .unwrap_or_else(|| "telegram api error".to_string())
                            .replace(&self.token, "[redacted]"),
                        retry_after: parameters.retry_after,
                    }
                    .into());
                }
            }
            return Err(TelegramError {
                status,
                description: body.replace(&self.token, "[redacted]"),
                retry_after: None,
            }
            .into());
        }

        // Serde's error can quote a server-controlled value, including a reflected token.
        // Retain the method diagnostic without retaining the raw decoding cause.
        let parsed: ApiResponse<R> = serde_json::from_str(&body)
            .map_err(|_| anyhow::anyhow!("telegram {method} JSON decode failed"))?;
        if !parsed.ok {
            return Err(TelegramError {
                status,
                description: parsed
                    .description
                    .unwrap_or_else(|| "telegram api error".to_string())
                    .replace(&self.token, "[redacted]"),
                retry_after: parsed
                    .parameters
                    .and_then(|parameters| parameters.retry_after),
            }
            .into());
        }

        parsed
            .result
            .ok_or_else(|| anyhow::anyhow!("telegram {method} returned ok without result"))
    }
}

fn classify_activity_presence(
    status: StatusCode,
    response: &serde_json::Value,
    request: &EditMessageText,
    topic: i64,
) -> ActivityPresence {
    use serde_json::json;
    if status == StatusCode::OK && response["ok"] == true {
        let message = &response["result"];
        if serde_json::from_value::<Message>(message.clone()).is_err() {
            return ActivityPresence::Unknown;
        }
        let entities = message
            .get("entities")
            .cloned()
            .unwrap_or_else(|| json!([]));
        let (expected_text, expected_entities) = if request.text == ACTIVITY_WORKING_HTML {
            (
                "💬",
                json!([{"type":"custom_emoji","offset":0,"length":2,"custom_emoji_id":"5240044552785515211"}]),
            )
        } else if !request.text.contains(['<', '>', '&']) {
            (request.text.as_str(), json!([]))
        } else {
            return ActivityPresence::Unknown;
        };
        if message["message_id"] == request.message_id
            && message.pointer("/chat/id") == Some(&json!(request.chat_id))
            && message
                .get("message_thread_id")
                .cloned()
                .unwrap_or_else(|| json!(0))
                == topic
            && message["text"] == expected_text
            && entities == expected_entities
        {
            return ActivityPresence::Present;
        }
    }
    if status == StatusCode::BAD_REQUEST && response["ok"] == false && response["error_code"] == 400
    {
        match response["description"].as_str() {
            Some(
                "Bad Request: message is not modified"
                | "Bad Request: message is not modified: specified new message content and reply markup are exactly the same as a current content and reply markup of the message",
            ) => return ActivityPresence::Present,
            Some("Bad Request: message to edit not found") => return ActivityPresence::Absent,
            _ => {}
        }
    }
    ActivityPresence::Unknown
}

#[derive(Debug)]
struct OutboundRateLimiter {
    // Only short in-memory scheduling decisions; never held across IO/await.
    state: StdMutex<OutboundSchedule>,
    changed: Notify,
}

#[derive(Debug, Default)]
struct OutboundSchedule {
    rate: OutboundLimiterState,
    cleanup: VecDeque<CleanupSlot>,
    next_id: u64,
}
#[derive(Debug)]
struct CleanupSlot {
    id: u64,
    chat_id: i64,
    deadline: Instant,
}

pub(crate) struct ActivityCleanupLease {
    outbound: Arc<OutboundRateLimiter>,
    id: u64,
    chat_id: i64,
    deadline: Instant,
}
impl Drop for ActivityCleanupLease {
    fn drop(&mut self) {
        self.outbound
            .state
            .lock()
            .expect("outbound scheduling mutex poisoned")
            .cleanup
            .retain(|slot| slot.id != self.id);
        self.outbound.changed.notify_waiters();
    }
}
impl Default for OutboundRateLimiter {
    fn default() -> Self {
        Self {
            state: StdMutex::new(OutboundSchedule::default()),
            changed: Notify::new(),
        }
    }
}

impl OutboundSchedule {
    fn admit(
        &mut self,
        chat_id: i64,
        cleanup_id: Option<u64>,
        now: Instant,
    ) -> Option<Result<(), Instant>> {
        self.cleanup.retain(|slot| slot.deadline > now);
        let deadline = match cleanup_id {
            Some(id) => Some(
                self.cleanup
                    .iter()
                    .find(|slot| slot.id == id && slot.chat_id == chat_id)?
                    .deadline,
            ),
            None => None,
        };
        let result = match self.cleanup.iter().find(|slot| slot.chat_id == chat_id) {
            Some(first) if cleanup_id != Some(first.id) => Err(first.deadline),
            _ => self.rate.acquire(chat_id, now),
        };
        // A backoff/next slot can be later than this lease. Wake at expiry even
        // without the caller's outer timeout; never hold priority past its budget.
        Some(result.map_err(|next| deadline.map_or(next, |limit| next.min(limit))))
    }
}

impl OutboundRateLimiter {
    fn cleanup_lease(self: &Arc<Self>, chat_id: i64, budget: Duration) -> ActivityCleanupLease {
        let deadline = Instant::now() + budget;
        let id = {
            let mut state = self
                .state
                .lock()
                .expect("outbound scheduling mutex poisoned");
            state.next_id = state
                .next_id
                .checked_add(1)
                .expect("cleanup sequence exhausted");
            let id = state.next_id;
            state.cleanup.push_back(CleanupSlot {
                id,
                chat_id,
                deadline,
            });
            id
        };
        self.changed.notify_waiters();
        ActivityCleanupLease {
            outbound: self.clone(),
            id,
            chat_id,
            deadline,
        }
    }

    async fn wait(&self, chat_id: i64) {
        let admitted = self.wait_for(chat_id, None).await;
        debug_assert!(admitted); // An ordinary request has no expiring lease.
    }

    async fn wait_for(&self, chat_id: i64, cleanup_id: Option<u64>) -> bool {
        loop {
            // Register before checking state, so dropping a lease cannot lose a wakeup.
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let next = {
                let mut state = self
                    .state
                    .lock()
                    .expect("outbound scheduling mutex poisoned");
                let now = Instant::now();
                state.admit(chat_id, cleanup_id, now)
            };
            match next {
                None => return false,
                Some(Ok(())) => return true,
                Some(Err(next_at)) => {
                    // A blocked ready caller sleeps on notify/deadline, never spins.
                    let wait = next_at.saturating_duration_since(Instant::now());
                    tokio::select! { _ = sleep(wait) => {}, _ = &mut changed => {} }
                }
            }
        }
    }

    async fn note_retry_after(&self, chat_id: i64, error: &anyhow::Error) {
        if let Some(retry_after) = telegram_retry_after(error) {
            self.backoff(chat_id, retry_after).await;
        }
    }

    async fn backoff(&self, chat_id: i64, retry_after: u64) {
        self.state
            .lock()
            .expect("outbound scheduling mutex poisoned")
            .rate
            .backoff(chat_id, Instant::now(), retry_after);
        self.changed.notify_waiters();
    }
}

#[derive(Debug, Default)]
struct OutboundLimiterState {
    next_global_at: Option<Instant>,
    next_chat_at: HashMap<i64, Instant>,
}

impl OutboundLimiterState {
    fn acquire(&mut self, chat_id: i64, now: Instant) -> std::result::Result<(), Instant> {
        let slot = self.next_available_at(chat_id, now);
        if slot > now {
            return Err(slot);
        }
        self.next_global_at =
            Some(now + Duration::from_millis(TELEGRAM_GLOBAL_OUTBOUND_INTERVAL_MS));
        self.next_chat_at
            .insert(chat_id, now + outbound_interval_for_chat(chat_id));
        Ok(())
    }

    fn next_available_at(&self, chat_id: i64, now: Instant) -> Instant {
        let next_global = self.next_global_at.unwrap_or(now);
        let next_chat = self.next_chat_at.get(&chat_id).copied().unwrap_or(now);
        next_global.max(next_chat).max(now)
    }

    fn backoff(&mut self, chat_id: i64, now: Instant, retry_after: u64) {
        let until = now + Duration::from_secs(retry_after.saturating_add(1));
        self.next_global_at = Some(self.next_global_at.unwrap_or(now).max(until));
        let next_chat = self.next_chat_at.entry(chat_id).or_insert(now);
        *next_chat = (*next_chat).max(until);
    }
}

pub fn outbound_interval_for_chat(chat_id: i64) -> Duration {
    if chat_id < 0 {
        Duration::from_millis(TELEGRAM_GROUP_OUTBOUND_INTERVAL_MS)
    } else {
        Duration::from_millis(TELEGRAM_PRIVATE_OUTBOUND_INTERVAL_MS)
    }
}

fn telegram_retry_after(error: &anyhow::Error) -> Option<u64> {
    error
        .downcast_ref::<TelegramError>()
        .and_then(|telegram| telegram.retry_after)
}

#[derive(Debug)]
pub struct TelegramError {
    pub status: StatusCode,
    pub description: String,
    pub retry_after: Option<u64>,
}

impl fmt::Display for TelegramError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "telegram api error {}: {}",
            self.status, self.description
        )
    }
}

impl Error for TelegramError {}

#[derive(Debug, Deserialize)]
struct ApiResponse<T> {
    ok: bool,
    result: Option<T>,
    description: Option<String>,
    parameters: Option<ResponseParameters>,
}

#[derive(Debug, Deserialize)]
struct ResponseParameters {
    retry_after: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Update {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub brazikai_shared_private_control: Option<crate::shared_private::Control>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub brazikai_shared_private_input: Option<crate::shared_private::Input>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub brazikai_group_input: Option<crate::group::Input>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub brazikai_group_control: Option<crate::group::Control>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub brazikai_dialog_control: Option<crate::dialog_control::Request>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub brazikai_ui_publication: Option<UiPublication>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub brazikai_conversation_control: Option<crate::conversation_control::Request>,
    #[serde(default)]
    pub brazikai_question_reply: Option<QuestionReply>,
    pub update_id: i64,
    pub brazikai_batch: Option<BrazikaiBatch>,
    pub message: Option<Message>,
    pub callback_query: Option<CallbackQuery>,
}

/// Root-only cosmetic hint, never a user message or dispatch authority.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UiPublication {
    pub version: u8,
    pub owner: i64,
    pub chat_id: i64,
    pub thread_id: i64,
    pub local_turn: i64,
    pub message_id: i64,
}

/// A broker release is one immutable virtual update, never one update per album item.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BrazikaiBatch {
    pub version: u8,
    pub batch_id: String,
    pub messages: Vec<Message>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "review_guard_field"
    )]
    pub review_settings_guard: Option<ReviewSettingsGuard>,
}

fn review_guard_field<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<ReviewSettingsGuard>, D::Error> {
    // Missing preserves V1; explicit null is a malformed guard, never a downgrade.
    Ok(Some(ReviewSettingsGuard::deserialize(d)?))
}

/// Authenticated broker assertion for one explicit, sealed settingsV2 review.
/// This content identity is not a signature; the broker verifies the signed seal.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ReviewSettingsGuard {
    pub version: u8,
    pub material_receipt: String,
    pub owner_id: i64,
    pub scope: String,
    pub session_id: i64,
    pub thread_id: String,
    pub binding_epoch: i64,
    pub settings_id: String,
    pub expected_effective_digest: String,
}

impl Update {
    pub fn has_other_shared_private_route(&self) -> bool {
        self.brazikai_group_input.is_some()
            || self.brazikai_group_control.is_some()
            || self.brazikai_dialog_control.is_some()
            || self.brazikai_conversation_control.is_some()
            || self.brazikai_ui_publication.is_some()
    }

    /// This marker is routing eligibility only. The broker shim must authenticate the
    /// signed material and exact native receipt before expanding it or writing upstream.
    pub fn prepared_material_steer_prompt(&self, trusted: bool, enabled: bool) -> Option<String> {
        if self
            .brazikai_batch
            .as_ref()?
            .review_settings_guard
            .is_some()
        {
            return None;
        }
        self.pure_prepared_material_prompt(trusted, enabled)
    }

    fn pure_prepared_material_prompt(&self, trusted: bool, enabled: bool) -> Option<String> {
        if !enabled
            || self.validate_broker_batch(trusted).is_err()
            || self.brazikai_dialog_control.is_some()
            || self.brazikai_question_reply.is_some()
            || self.brazikai_conversation_control.is_some()
            || self.callback_query.is_some()
        {
            return None;
        }
        let batch = self.brazikai_batch.as_ref()?;
        if batch.messages.len() != 1 {
            return None;
        }
        let message = self.message.as_ref()?;
        let value = serde_json::to_value(message).ok()?;
        if value.as_object()?.iter().any(|(key, value)| {
            !value.is_null()
                && value.as_array().is_none_or(|array| !array.is_empty())
                && !matches!(
                    key.as_str(),
                    "message_id" | "message_thread_id" | "from" | "chat" | "text"
                )
        }) {
            return None;
        }
        let id = message
            .text
            .as_deref()?
            .strip_prefix("Материалы пользователя\n[BRAZIKAI_MATERIAL_V1:")?
            .strip_suffix(']')?;
        if id.len() != 36
            || !id.bytes().enumerate().all(|(i, c)| {
                if [8, 13, 18, 23].contains(&i) {
                    c == b'-'
                } else {
                    c.is_ascii_digit() || (b'a'..=b'f').contains(&c)
                }
            })
        {
            return None;
        }
        Some(material_prompt(&batch.messages))
    }

    pub fn validate_review_settings_guard(&self, trusted: bool, enabled: bool) -> Result<()> {
        let Some(guard) = self
            .brazikai_batch
            .as_ref()
            .and_then(|b| b.review_settings_guard.as_ref())
        else {
            return Ok(());
        };
        let batch = self.brazikai_batch.as_ref().unwrap();
        let anchor = self
            .message
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("review anchor missing"))?;
        let hexadecimal = |s: &str| {
            s.len() == 64
                && s.bytes()
                    .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
        };
        anyhow::ensure!(
            trusted
                && enabled
                && self.pure_prepared_material_prompt(trusted, true).is_some()
                && self.brazikai_group_control.is_none()
                && self.brazikai_group_input.is_none()
                && self.brazikai_ui_publication.is_none()
                && batch
                    .batch_id
                    .strip_prefix("human-review:")
                    .and_then(|id| id.parse::<i64>().ok())
                    .is_some_and(|id| id > 0)
                && guard.version == 1
                && guard.owner_id > 0
                && guard.session_id > 0
                && guard.binding_epoch >= 0
                && !guard.thread_id.is_empty()
                && guard.thread_id.len() <= 128
                && hexadecimal(&guard.settings_id)
                && hexadecimal(&guard.expected_effective_digest)
                && uuid::Uuid::parse_str(&guard.material_receipt).is_ok()
                && anchor.text.as_deref()
                    == Some(
                        format!(
                            "Материалы пользователя\n[BRAZIKAI_MATERIAL_V1:{}]",
                            guard.material_receipt
                        )
                        .as_str()
                    )
                && anchor
                    .from
                    .as_ref()
                    .is_some_and(|from| from.id == guard.owner_id && !from.is_bot)
                && guard.scope
                    == format!(
                        "{}:{}",
                        anchor.chat.id,
                        anchor.message_thread_id.unwrap_or(0)
                    ),
            "invalid sealed review settings guard"
        );
        Ok(())
    }

    /// Validate every constituent before authentication, downloads or native side effects.
    pub fn validate_broker_batch(&self, trusted: bool) -> Result<()> {
        let Some(batch) = &self.brazikai_batch else {
            return Ok(());
        };
        if !trusted {
            bail!("broker batch extension is disabled");
        }
        if batch.version != 1
            || batch.batch_id.is_empty()
            || batch.batch_id.len() > 128
            || batch.messages.is_empty()
            || batch.messages.len() > 32
            || serde_json::to_vec(batch)?.len() > 262_144
            || self.callback_query.is_some()
        {
            bail!("invalid broker batch bounds");
        }
        let anchor = self
            .message
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("batch anchor required"))?;
        let owner = anchor
            .from
            .as_ref()
            .filter(|user| !user.is_bot)
            .ok_or_else(|| anyhow::anyhow!("batch owner required"))?
            .id;
        let mut ids = std::collections::HashSet::new();
        for message in &batch.messages {
            if message.chat.id != anchor.chat.id
                || message.chat.kind != anchor.chat.kind
                || message.message_thread_id != anchor.message_thread_id
                || !message
                    .from
                    .as_ref()
                    .is_some_and(|user| user.id == owner && !user.is_bot)
                || !ids.insert(message.message_id)
                || message.forum_topic_edited.is_some()
            {
                bail!("broker batch scope mismatch");
            }
        }
        if serde_json::to_value(anchor)? != serde_json::to_value(&batch.messages[0])? {
            bail!("broker batch anchor mismatch");
        }
        Ok(())
    }
}

/// Quoted reply content is context only. Reply attachments are deliberately not downloaded:
/// they were not necessarily authorized as constituent owner inputs by the broker.
pub fn material_prompt(messages: &[Message]) -> String {
    let mut parts = Vec::new();
    for message in messages {
        let mut part = format!("[Telegram material {}]", message.message_id);
        if let Some(group) = &message.media_group_id {
            part.push_str(&format!("\nAlbum: {group}"));
        }
        if let Some(origin) = &message.forward_origin {
            part.push_str(&format!("\nForward: {origin}"));
        } else if message.forward_date.is_some() {
            part.push_str("\nForwarded material");
        }
        if let Some(text) = message.text.as_deref().or(message.caption.as_deref()) {
            part.push('\n');
            part.push_str(text);
        }
        if let Some(reply) = &message.reply_to_message {
            part.push_str(&format!(
                "\n[Quoted reply {}]\n{}",
                reply.message_id,
                reply
                    .text
                    .as_deref()
                    .or(reply.caption.as_deref())
                    .unwrap_or("[non-text reply; attachments excluded]")
            ));
        }
        parts.push(part);
    }
    parts.join("\n\n")
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Message {
    pub message_id: i64,
    pub message_thread_id: Option<i64>,
    pub from: Option<User>,
    pub chat: Chat,
    pub text: Option<String>,
    pub reply_to_message: Option<ReplyMessage>,
    pub caption: Option<String>,
    pub forward_origin: Option<serde_json::Value>,
    pub forward_date: Option<i64>,
    pub media_group_id: Option<String>,
    #[serde(default)]
    pub photo: Vec<PhotoSize>,
    pub document: Option<Document>,
    pub audio: Option<Audio>,
    pub voice: Option<Voice>,
    pub video: Option<Video>,
    pub forum_topic_edited: Option<ForumTopicEdited>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ForumTopicEdited {
    pub name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplyMessage {
    pub message_id: i64,
    pub from: Option<User>,
    pub text: Option<String>,
    pub caption: Option<String>,
    #[serde(flatten)]
    pub context: serde_json::Map<String, serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CallbackQuery {
    pub id: String,
    pub from: User,
    pub message: Option<Message>,
    pub data: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct User {
    pub id: i64,
    pub is_bot: bool,
    #[allow(dead_code)]
    pub first_name: String,
    pub username: Option<String>,
    pub has_topics_enabled: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Chat {
    pub id: i64,
    #[serde(rename = "type")]
    pub kind: String,
    pub is_forum: Option<bool>,
    pub username: Option<String>,
    pub title: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PhotoSize {
    pub file_id: String,
    pub width: i64,
    pub height: i64,
    pub file_size: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Document {
    pub file_id: String,
    pub file_name: Option<String>,
    pub mime_type: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Audio {
    pub file_id: String,
    pub file_name: Option<String>,
    pub mime_type: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Voice {
    pub file_id: String,
    pub mime_type: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Video {
    pub file_id: String,
    pub file_name: Option<String>,
    pub mime_type: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct File {
    pub file_path: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ForumTopic {
    pub message_thread_id: i64,
    pub name: String,
}

#[derive(Debug, Clone, Deserialize)]
/// Catalog entry whose optional fields are validated before display in the picker.
pub struct TopicIconSticker {
    pub emoji: Option<String>,
    pub custom_emoji_id: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct BotCommand {
    pub command: String,
    pub description: String,
}

/// Private transport metadata. Visible text and opaque tokens never authorize a reply.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuestionMetadata {
    pub schema: u8,
    pub request_key: String,
    pub question_id: String,
    pub question_index: usize,
    pub question_count: usize,
    pub revision: u32,
    pub owner_user_id: i64,
    pub native_thread_id: String,
    pub native_turn_id: String,
    pub native_request_id: crate::user_input::NativeRequestId,
    pub item_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuestionReply {
    pub schema: u8,
    pub request_key: String,
    pub question_id: String,
    pub message_id: i64,
    pub revision: u32,
}

#[derive(Debug, Clone, Serialize)]
pub struct SendMessage {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub brazikai_question: Option<QuestionMetadata>,
    pub chat_id: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message_thread_id: Option<i64>,
    pub text: String,
    pub parse_mode: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub link_preview_options: Option<LinkPreviewOptions>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reply_markup: Option<InlineKeyboardMarkup>,
}

#[derive(Debug, Clone, Serialize)]
pub struct EditMessageText {
    pub chat_id: i64,
    pub message_id: i64,
    pub text: String,
    pub parse_mode: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub link_preview_options: Option<LinkPreviewOptions>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reply_markup: Option<InlineKeyboardMarkup>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SendMessageDraft {
    pub chat_id: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message_thread_id: Option<i64>,
    pub draft_id: i64,
    pub text: String,
    pub parse_mode: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct InlineKeyboardMarkup {
    pub inline_keyboard: Vec<Vec<InlineKeyboardButton>>,
}

#[derive(Debug, Clone, Serialize)]
pub struct InlineKeyboardButton {
    pub text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub callback_data: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct LinkPreviewOptions {
    pub is_disabled: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChatAction {
    Typing,
    UploadPhoto,
    UploadDocument,
    UploadVideo,
    UploadAudio,
}

impl ChatAction {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Typing => "typing",
            Self::UploadPhoto => "upload_photo",
            Self::UploadDocument => "upload_document",
            Self::UploadVideo => "upload_video",
            Self::UploadAudio => "upload_audio",
        }
    }
}

impl SendMessage {
    pub fn html(chat_id: i64, thread_id: Option<i64>, text: String) -> Self {
        Self {
            chat_id,
            message_thread_id: thread_id,
            text,
            parse_mode: "HTML".to_string(),
            link_preview_options: Some(LinkPreviewOptions { is_disabled: true }),
            reply_markup: None,
            brazikai_question: None,
        }
    }
}

impl EditMessageText {
    pub fn html(chat_id: i64, message_id: i64, text: String) -> Self {
        Self {
            chat_id,
            message_id,
            text,
            parse_mode: "HTML".to_string(),
            link_preview_options: Some(LinkPreviewOptions { is_disabled: true }),
            reply_markup: None,
        }
    }
}

impl SendMessageDraft {
    pub fn html(chat_id: i64, thread_id: Option<i64>, draft_id: i64, text: String) -> Self {
        Self {
            chat_id,
            message_thread_id: thread_id,
            draft_id,
            text,
            parse_mode: "HTML".to_string(),
        }
    }
}

pub fn normalize_command(text: &str, bot_username: Option<&str>) -> Option<(String, String)> {
    let trimmed = text.trim();
    if !trimmed.starts_with('/') {
        return None;
    }
    let mut split = trimmed.splitn(2, char::is_whitespace);
    let raw_command = split.next()?.trim();
    let args = split.next().unwrap_or("").trim().to_string();
    let command_without_slash = raw_command.trim_start_matches('/');
    let (name, mention) = command_without_slash
        .split_once('@')
        .unwrap_or((command_without_slash, ""));
    if !mention.is_empty() {
        let expected = bot_username.unwrap_or_default();
        if !expected.is_empty() && !mention.eq_ignore_ascii_case(expected) {
            return None;
        }
    }
    Some((format!("/{}", name.to_lowercase()), args))
}

pub fn is_foreign_bot_command(text: &str, bot_username: Option<&str>) -> bool {
    let trimmed = text.trim();
    if !trimmed.starts_with('/') {
        return false;
    }
    let raw_command = trimmed.split_whitespace().next().unwrap_or_default().trim();
    let command_without_slash = raw_command.trim_start_matches('/');
    let Some((_, mention)) = command_without_slash.split_once('@') else {
        return false;
    };
    let expected = bot_username.unwrap_or_default();
    !mention.is_empty() && !expected.is_empty() && !mention.eq_ignore_ascii_case(expected)
}

pub fn preferred_image_file_id(message: &Message) -> Option<&str> {
    if let Some(document) = &message.document {
        if document
            .mime_type
            .as_deref()
            .unwrap_or_default()
            .starts_with("image/")
        {
            return Some(document.file_id.as_str());
        }
    }

    message
        .photo
        .iter()
        .max_by_key(|size| size.file_size.unwrap_or(size.width * size.height))
        .map(|photo| photo.file_id.as_str())
}

#[cfg(test)]
mod rate_limit_tests {
    use super::*;

    #[test]
    fn cleanup_priority_is_fifo_per_chat_and_preserves_rate_spacing() {
        let limiter = Arc::new(OutboundRateLimiter::default());
        let first = limiter.cleanup_lease(-11, ACTIVITY_HTTP_DEADLINE);
        let second = limiter.cleanup_lease(-11, ACTIVITY_HTTP_DEADLINE);
        let now = Instant::now();
        {
            let mut state = limiter.state.lock().unwrap();
            assert_eq!(state.rate.acquire(-11, now), Ok(()));
            let slot = now + outbound_interval_for_chat(-11);
            // Even a ready ordinary/cosmetic caller cannot take the cleanup slot.
            assert_eq!(state.admit(-11, None, slot), Some(Err(first.deadline)));
            assert_eq!(
                state.admit(-11, Some(second.id), slot),
                Some(Err(first.deadline))
            );
            assert_eq!(state.admit(-11, Some(first.id), now), Some(Err(slot)));
            assert_eq!(state.admit(-11, Some(first.id), slot), Some(Ok(())));
            // Priority does not bypass either global or group rate budgets.
            assert_eq!(
                state.admit(12, None, slot),
                Some(Err(slot + Duration::from_millis(40)))
            );
            assert_eq!(
                state.admit(12, None, slot + Duration::from_millis(40)),
                Some(Ok(()))
            );
            assert_eq!(
                state.admit(-11, Some(first.id), slot),
                Some(Err(first.deadline))
            );
        }
        drop(first);
        let mut state = limiter.state.lock().unwrap();
        assert_eq!(
            state.admit(-11, Some(second.id), now),
            Some(Err(second.deadline))
        );
        // Ordinary traffic becomes eligible without any permanent reservation.
        state.cleanup.clear();
        let after = now + outbound_interval_for_chat(-11) * 2;
        assert_eq!(state.admit(-11, None, after), Some(Ok(())));
    }

    #[tokio::test]
    async fn cleanup_drop_wakes_waiters_and_other_chats_remain_live() {
        let limiter = Arc::new(OutboundRateLimiter::default());
        let lease = limiter.cleanup_lease(-11, ACTIVITY_HTTP_DEADLINE);
        // Another chat uses its own available slot while this chat is reserved.
        limiter.wait(12).await;
        let mut ordinary = Box::pin(limiter.wait(-11));
        assert!(
            tokio::time::timeout(Duration::ZERO, &mut ordinary)
                .await
                .is_err()
        );
        drop(lease);
        tokio::time::timeout(Duration::from_secs(1), ordinary)
            .await
            .unwrap();
        assert!(limiter.state.lock().unwrap().cleanup.is_empty());
    }

    #[tokio::test]
    async fn cancelled_cleanup_scope_releases_priority_and_expiry_is_pre_http() {
        let limiter = Arc::new(OutboundRateLimiter::default());
        let lease = limiter.cleanup_lease(-11, ACTIVITY_HTTP_DEADLINE);
        assert!(
            tokio::time::timeout(Duration::ZERO, async move {
                let _lease = lease;
                std::future::pending::<()>().await;
            })
            .await
            .is_err()
        );
        assert!(limiter.state.lock().unwrap().cleanup.is_empty());
        limiter.wait(-11).await;
        let expired = limiter.cleanup_lease(-11, Duration::ZERO);
        assert!(!limiter.wait_for(-11, Some(expired.id)).await);
        assert!(limiter.state.lock().unwrap().cleanup.is_empty());
    }

    #[tokio::test]
    async fn cleanup_queue_deadline_expires_before_a_later_rate_slot() {
        let limiter = Arc::new(OutboundRateLimiter::default());
        limiter.wait(-11).await;
        let lease = limiter.cleanup_lease(-11, Duration::from_millis(20));
        assert!(
            !tokio::time::timeout(
                Duration::from_secs(1),
                limiter.wait_for(-11, Some(lease.id))
            )
            .await
            .unwrap()
        );
        assert!(limiter.state.lock().unwrap().cleanup.is_empty());
        // Expiration did not consume the next group slot.
        let state = limiter.state.lock().unwrap();
        assert!(state.rate.next_available_at(-11, Instant::now()) > Instant::now());
    }

    #[test]
    fn outbound_limiter_spaces_group_messages() {
        let mut state = OutboundLimiterState::default();
        let now = Instant::now();

        let first = state.acquire(-100123, now);
        let second = state.acquire(-100123, now);

        assert_eq!(first, Ok(()));
        assert_eq!(
            second.unwrap_err().duration_since(now),
            Duration::from_millis(TELEGRAM_GROUP_OUTBOUND_INTERVAL_MS)
        );
    }

    #[test]
    fn outbound_limiter_spaces_private_messages() {
        let mut state = OutboundLimiterState::default();
        let now = Instant::now();

        let first = state.acquire(123, now);
        let second = state.acquire(123, now);

        assert_eq!(first, Ok(()));
        assert_eq!(
            second.unwrap_err().duration_since(now),
            Duration::from_millis(TELEGRAM_PRIVATE_OUTBOUND_INTERVAL_MS)
        );
    }

    #[test]
    fn outbound_limiter_applies_global_spacing_between_chats() {
        let mut state = OutboundLimiterState::default();
        let now = Instant::now();

        let first = state.acquire(1, now);
        let second = state.acquire(2, now);

        assert_eq!(first, Ok(()));
        assert_eq!(
            second.unwrap_err().duration_since(now),
            Duration::from_millis(TELEGRAM_GLOBAL_OUTBOUND_INTERVAL_MS)
        );
    }

    #[test]
    fn outbound_limiter_extends_chat_after_retry_after() {
        let mut state = OutboundLimiterState::default();
        let now = Instant::now();
        state.backoff(-100123, now, 7);

        let next = state.acquire(-100123, now);

        assert_eq!(
            next.unwrap_err().duration_since(now),
            Duration::from_secs(8)
        );
    }

    #[test]
    fn outbound_limiter_rechecks_backoff_after_waiting() {
        let mut state = OutboundLimiterState::default();
        let now = Instant::now();

        assert_eq!(state.acquire(-100123, now), Ok(()));
        let queued_at = state.acquire(-100123, now).unwrap_err();
        state.backoff(-100123, now, 7);

        assert_eq!(
            queued_at.duration_since(now),
            Duration::from_millis(TELEGRAM_GROUP_OUTBOUND_INTERVAL_MS)
        );
        assert_eq!(
            state
                .acquire(-100123, queued_at)
                .unwrap_err()
                .duration_since(now),
            Duration::from_secs(8)
        );
    }

    #[test]
    fn send_message_draft_payload_includes_draft_id() {
        let payload = SendMessageDraft::html(42, Some(7), 123, "partial".to_string());
        let value = serde_json::to_value(payload).unwrap();

        assert_eq!(value["chat_id"], 42);
        assert_eq!(value["message_thread_id"], 7);
        assert_eq!(value["draft_id"], 123);
        assert_eq!(value["text"], "partial");
        assert_eq!(value["parse_mode"], "HTML");
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn serve_api(
        replies: Vec<(u16, serde_json::Value)>,
    ) -> (
        String,
        std::thread::JoinHandle<Vec<(String, serde_json::Value)>>,
    ) {
        serve_api_before_reply(replies, |_| {})
    }

    pub(crate) fn serve_api_before_reply(
        replies: Vec<(u16, serde_json::Value)>,
        mut before_reply: impl FnMut(usize) + Send + 'static,
    ) -> (
        String,
        std::thread::JoinHandle<Vec<(String, serde_json::Value)>>,
    ) {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        listener.set_nonblocking(true).unwrap();
        let worker = std::thread::spawn(move || {
            let mut requests = Vec::new();
            for (index, (status, value)) in replies.into_iter().enumerate() {
                let deadline = Instant::now() + Duration::from_secs(5);
                let mut stream = loop {
                    match listener.accept() {
                        Ok((stream, _)) => break stream,
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            assert!(Instant::now() < deadline, "missing HTTP request");
                            std::thread::sleep(Duration::from_millis(5));
                        }
                        Err(error) => panic!("test HTTP accept: {error}"),
                    }
                };
                // macOS inherits the listener's nonblocking flag on accepted sockets.
                // The fixture uses bounded blocking reads on every supported platform.
                stream.set_nonblocking(false).unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .unwrap();
                let mut bytes = Vec::new();
                let split = loop {
                    let mut byte = [0u8; 1];
                    stream.read_exact(&mut byte).unwrap();
                    bytes.push(byte[0]);
                    if bytes.ends_with(b"\r\n\r\n") {
                        break bytes.len();
                    }
                };
                let header = String::from_utf8(bytes).unwrap();
                let length: usize = header
                    .lines()
                    .find_map(|line| {
                        let (key, val) = line.split_once(':')?;
                        key.eq_ignore_ascii_case("content-length")
                            .then(|| val.trim().parse().unwrap())
                    })
                    .unwrap_or(0);
                assert!(length <= 8192);
                let mut body = vec![0; length];
                stream.read_exact(&mut body).unwrap();
                assert_eq!(split, header.len());
                requests.push((
                    header.lines().next().unwrap().to_string(),
                    if body.is_empty() || header.contains("multipart/form-data") {
                        serde_json::Value::Null
                    } else {
                        serde_json::from_slice(&body).unwrap()
                    },
                ));
                before_reply(index);
                let body = value.to_string();
                write!(stream, "HTTP/1.1 {status} Test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
            }
            requests
        });
        (address, worker)
    }

    #[tokio::test]
    async fn actual_api_and_network_failures_never_expose_the_token() {
        let token = "synthetic-secret-token";
        let (api, server) = serve_api(vec![(
            400,
            serde_json::json!({
                "ok": false, "description": format!("reflected bot{token}")
            }),
        )]);
        let client = TelegramClient::new(token.to_string(), api.clone());
        let error = client.get_me().await.unwrap_err();
        assert!(!format!("{error:#}").contains(token));
        assert!(format!("{error:#}").contains("[redacted]"));
        assert!(server.join().unwrap()[0].0.contains("/getMe"));
        let error = client.get_me().await.unwrap_err();
        assert!(!format!("{error:#}").contains(token));
        assert!(!format!("{error:?}").contains(token));
    }

    #[tokio::test]
    async fn malformed_success_decoding_never_retains_a_reflected_token() {
        let token = "synthetic-secret-token";
        let (api, server) = serve_api(vec![
            (200, serde_json::json!({"ok":true,"result":token})),
            (200, serde_json::json!({"ok":true,"result":token})),
        ]);
        let client = TelegramClient::new(token.to_string(), api);
        let error = client.get_me().await.unwrap_err();
        assert!(!format!("{error:#}").contains(token));
        assert!(!format!("{error:?}").contains(token));
        assert!(error.to_string().contains("getMe JSON decode failed"));
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), "synthetic upload").unwrap();
        use sha2::{Digest, Sha256};
        let manifest = crate::delivery::FileManifest {
            field: "document".into(),
            filename: "fixture.txt".into(),
            size: 16,
            sha256: format!("{:x}", Sha256::digest(b"synthetic upload")),
        };
        let proof = crate::delivery::DeliveryProof {
            schema: 1,
            op_id: "fixture-op".into(),
            session_id: 1,
            turn_id: 2,
            native_instance_id: "fixture-instance".into(),
            provider_thread_id: "thread".into(),
            provider_turn_id: "turn".into(),
            item_id: "artifact:fixture.txt".into(),
            chunk_index: 0,
            revision: 0,
            method: "sendDocument".into(),
            chat_id: 100,
            message_thread_id: 7,
            payload_sha256: crate::activity_send::payload_sha256(&manifest.payload(100, 7))
                .unwrap(),
            file_manifest: Some(manifest),
        };
        let error = client
            .deliver_artifact(&proof, std::fs::File::open(file.path()).unwrap(), false)
            .await
            .unwrap_err();
        assert!(!format!("{error:#}").contains(token));
        assert!(!format!("{error:?}").contains(token));
        assert!(
            error
                .to_string()
                .contains("sendDocument JSON decode failed")
        );
        let requests = server.join().unwrap();
        assert!(requests[1].0.contains("/sendDocument"));
    }

    #[tokio::test]
    async fn activity_send_protocol_requires_exact_capability_and_fails_closed_again() {
        let valid = serde_json::json!({"ok":true,"result":{"protocol":"brazikai-activity","schema":1,"activity_send_v1":true,"native_op_proof":true,"cosmetic_ledger":true}});
        let (base, server) = serve_api(vec![
            (200, serde_json::json!({"ok":true,"result":true})),
            (200, valid),
            (200, serde_json::json!({"ok":true,"result":false})),
        ]);
        let client = TelegramClient::new("synthetic".into(), base);
        assert!(client.require_activity_send_protocol().await.is_err());
        assert!(!client.activity_send_v1.load(Ordering::SeqCst));
        client.require_activity_send_protocol().await.unwrap();
        assert!(client.activity_send_v1.load(Ordering::SeqCst));
        assert!(client.require_activity_send_protocol().await.is_err());
        let result = client
            .send_qualified_activity_message(
                SendMessage::html(-11, Some(7), "not sent".into()),
                &CancellationToken::new(),
                |_| panic!("no qualified callback before negotiation"),
            )
            .await;
        assert!(matches!(
            result,
            Err(ActivityOutboundError::NotDispatched(_))
        ));
        let requests = server.join().unwrap();
        assert_eq!(requests.len(), 3);
        assert!(requests.iter().all(|(path, _)| {
            path.split_whitespace()
                .nth(1)
                .is_some_and(|p| p.ends_with("/brazikaiActivityCapabilities"))
        }));
    }

    #[tokio::test]
    async fn question_protocol_requires_explicit_broker_capability() {
        let (base, server) = serve_api(vec![
            (200, serde_json::json!({"ok":true,"result":true})),
            (
                200,
                serde_json::json!({"ok":true,"result":{"protocol":"brazikai-question","schema":2,"outbound_receipts":true,"qualified_replies":true}}),
            ),
        ]);
        let client = TelegramClient::new("synthetic-capability".into(), base);
        assert!(client.require_question_protocol().await.is_err());
        client.require_question_protocol().await.unwrap();
        let requests = server.join().unwrap();
        assert!(requests.iter().all(|(path, _)| {
            path.split_whitespace()
                .nth(1)
                .is_some_and(|p| p.ends_with("/brazikaiQuestionCapabilities"))
        }));
    }

    #[tokio::test]
    async fn retention_handshake_requires_explicit_pinned_issuer() {
        let issuer = crate::question_retention::Issuer {
            installation: "fixture".into(),
            worker: "own-worker".into(),
            provider: "codex".into(),
        };
        let supported = serde_json::json!({"schema":1,"staged_enqueue":true,"control_validity":1,"qualified_shim_recheck":true,"issuer":issuer});
        let mut other = supported.clone();
        other["issuer"]["worker"] = serde_json::json!("other-worker");
        let (base, server) = serve_api(vec![
            (200, serde_json::json!({"ok":true,"result":{"schema":2}})),
            (
                200,
                serde_json::json!({"ok":true,"result":{"question_retention":other}}),
            ),
            (
                200,
                serde_json::json!({"ok":true,"result":{"question_retention":supported}}),
            ),
        ]);
        let client = TelegramClient::new("synthetic".into(), base);
        assert!(client.require_question_retention(&issuer).await.is_err());
        assert!(client.require_question_retention(&issuer).await.is_err());
        client.require_question_retention(&issuer).await.unwrap();
        server.join().unwrap();
    }

    #[test]
    fn detects_foreign_bot_command_mentions() {
        assert!(is_foreign_bot_command(
            "/status@other_bot",
            Some("telecodex_bot")
        ));
        assert!(!is_foreign_bot_command(
            "/status@telecodex_bot",
            Some("telecodex_bot")
        ));
        assert!(!is_foreign_bot_command("/status", Some("telecodex_bot")));
    }
}

#[cfg(test)]
mod broker_batch_tests {
    use super::*;
    fn batch() -> serde_json::Value {
        let first = serde_json::json!({"message_id":1,"message_thread_id":7,
            "chat":{"id":-100,"type":"supergroup"},"from":{"id":100,"is_bot":false,"first_name":"Owner"},
            "text":"/stop","forward_origin":{"type":"hidden_user","sender_user_name":"Source"},"media_group_id":"album"});
        let mut second = first.clone();
        second["message_id"] = 2.into();
        second.as_object_mut().unwrap().remove("text");
        second["caption"] = "/new".into();
        serde_json::json!({"update_id":1,"message":first,"brazikai_batch":{"version":1,"batch_id":"batch-1","messages":[first,second]}})
    }
    #[test]
    fn prepared_steer_requires_exact_trusted_single_marker_envelope() {
        let marker =
            "Материалы пользователя\n[BRAZIKAI_MATERIAL_V1:12345678-1234-abcd-1234-123456789abc]";
        let message = serde_json::json!({"message_id":1,"message_thread_id":7,
            "chat":{"id":100,"type":"private"},"from":{"id":100,"is_bot":false,"first_name":"Owner"},"text":marker});
        let value = serde_json::json!({"update_id":2,"message":message,"brazikai_batch":{"version":1,"batch_id":"batch-2","messages":[message]}});
        let update: Update = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(
            update.prepared_material_steer_prompt(true, true).unwrap(),
            format!("[Telegram material 1]\n{marker}")
        );
        assert!(update.prepared_material_steer_prompt(false, true).is_none());
        assert!(update.prepared_material_steer_prompt(true, false).is_none());
        for (field, content) in [
            ("text", serde_json::json!(format!("{marker}\n/stop"))),
            ("caption", serde_json::json!("caption")),
            ("forward_date", serde_json::json!(1)),
            (
                "reply_to_message",
                serde_json::json!({"message_id":9,"text":"reply"}),
            ),
            (
                "photo",
                serde_json::json!([{"file_id":"file","width":1,"height":1}]),
            ),
        ] {
            let mut bad = value.clone();
            bad["message"][field] = content.clone();
            bad["brazikai_batch"]["messages"][0][field] = content;
            assert!(
                serde_json::from_value::<Update>(bad)
                    .unwrap()
                    .prepared_material_steer_prompt(true, true)
                    .is_none(),
                "{field}"
            );
        }
        let mut bad = value.clone();
        bad["brazikai_batch"]["messages"]
            .as_array_mut()
            .unwrap()
            .push(message);
        assert!(
            serde_json::from_value::<Update>(bad)
                .unwrap()
                .prepared_material_steer_prompt(true, true)
                .is_none()
        );
        let mut bad = value;
        bad.as_object_mut().unwrap().remove("brazikai_batch");
        assert!(
            serde_json::from_value::<Update>(bad)
                .unwrap()
                .prepared_material_steer_prompt(true, true)
                .is_none()
        );
    }
    #[test]
    fn broker_extension_is_opt_in_and_material_metadata_roundtrips() {
        let update: Update = serde_json::from_value(batch()).unwrap();
        assert!(update.validate_broker_batch(false).is_err());
        update.validate_broker_batch(true).unwrap();
        let materials = &update.brazikai_batch.as_ref().unwrap().messages;
        let prompt = material_prompt(materials);
        assert!(
            prompt.contains("/stop")
                && prompt.contains("/new")
                && prompt.contains("Source")
                && prompt.contains("Album: album")
        );
        let restored: Update =
            serde_json::from_str(&serde_json::to_string(&update).unwrap()).unwrap();
        restored.validate_broker_batch(true).unwrap();
    }
    #[test]
    fn validates_entire_batch_before_side_effects() {
        let original = batch();
        for (key, value) in [
            ("message_thread_id", serde_json::json!(8)),
            ("chat", serde_json::json!({"id":-200,"type":"supergroup"})),
            (
                "from",
                serde_json::json!({"id":200,"is_bot":false,"first_name":"Other"}),
            ),
            ("message_id", serde_json::json!(1)),
        ] {
            let mut bad = original.clone();
            bad["brazikai_batch"]["messages"][1][key] = value;
            assert!(
                serde_json::from_value::<Update>(bad)
                    .unwrap()
                    .validate_broker_batch(true)
                    .is_err(),
                "{key}"
            );
        }
        for messages in [vec![], vec![original["message"].clone(); 33]] {
            let mut bad = original.clone();
            bad["brazikai_batch"]["messages"] = serde_json::json!(messages);
            assert!(
                serde_json::from_value::<Update>(bad)
                    .unwrap()
                    .validate_broker_batch(true)
                    .is_err()
            );
        }
        let mut bad = original.clone();
        bad["brazikai_batch"]["version"] = 2.into();
        assert!(
            serde_json::from_value::<Update>(bad)
                .unwrap()
                .validate_broker_batch(true)
                .is_err()
        );
        let mut bad = original.clone();
        bad["message"]["text"] = "different anchor".into();
        assert!(
            serde_json::from_value::<Update>(bad)
                .unwrap()
                .validate_broker_batch(true)
                .is_err()
        );
        let mut bad = original;
        bad["brazikai_batch"]["messages"][1]["caption"] = "x".repeat(262145).into();
        assert!(
            serde_json::from_value::<Update>(bad)
                .unwrap()
                .validate_broker_batch(true)
                .is_err()
        );
    }
}

#[cfg(test)]
mod activity_outbound_tests {
    use super::*;
    fn activity_reply(id: i64) -> (u16, serde_json::Value) {
        (
            200,
            serde_json::json!({"ok":true,"result":{"message_id":id,"chat":{"id":-11,"type":"supergroup"},"message_thread_id":7}}),
        )
    }

    #[tokio::test]
    async fn expired_cleanup_lease_never_starts_http() {
        let (api, server) = crate::telegram::tests::serve_api(vec![]);
        let client = TelegramClient::new("synthetic".into(), api);
        let expired = client.outbound.cleanup_lease(-11, Duration::ZERO);
        assert!(matches!(
            client.delete_activity_cleanup(&expired, 11).await,
            Err(ActivityOutboundError::NotDispatched(_))
        ));
        assert!(server.join().unwrap().is_empty());
    }

    #[tokio::test]
    async fn activity_waits_for_normal_local_slot_before_starting_http_budget() {
        let (api, server) =
            crate::telegram::tests::serve_api(vec![activity_reply(11), activity_reply(12)]);
        let client = TelegramClient::new("synthetic".into(), api);
        client
            .send_message(SendMessage::html(
                -11,
                Some(7),
                "preceding normal message".to_string(),
            ))
            .await
            .unwrap();
        let count = std::sync::atomic::AtomicUsize::new(0);
        let result: Message = client
            .post_activity(
                -11,
                "sendMessage",
                SendMessage::html(-11, Some(7), "activity".to_string()),
                &CancellationToken::new(),
                |_| {
                    count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Ok(())
                },
                ActivityRequestBudget {
                    queue: Duration::from_secs(5),
                    http: Duration::from_secs(2),
                },
            )
            .await
            .unwrap();
        assert_eq!(result.message_id, 12);
        assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 1);
        let requests = server.join().unwrap();
        assert_eq!(requests.len(), 2);
        assert!(
            requests
                .iter()
                .all(|(_, body)| body.get("brazikai_activity").is_none()),
            "legacy/direct requests never contain private activity proof"
        );
    }

    #[tokio::test]
    async fn activity_queue_timeout_cancel_and_callback_failure_never_start_http() {
        let (api, server) = crate::telegram::tests::serve_api(vec![activity_reply(11)]);
        let client = TelegramClient::new("synthetic".into(), api);
        client
            .send_message(SendMessage::html(
                -11,
                Some(7),
                "preceding normal message".to_string(),
            ))
            .await
            .unwrap();
        let count = std::sync::atomic::AtomicUsize::new(0);
        let cancel = CancellationToken::new();
        for cancelled in [false, true] {
            if cancelled {
                cancel.cancel();
            }
            let result: std::result::Result<Message, _> = client
                .post_activity(
                    -11,
                    "sendMessage",
                    SendMessage::html(-11, Some(7), "must not send".to_string()),
                    &cancel,
                    |_| {
                        count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        Ok(())
                    },
                    ActivityRequestBudget {
                        queue: Duration::ZERO,
                        http: Duration::from_secs(2),
                    },
                )
                .await;
            let expected = if cancelled {
                ActivityDeferral::Cancelled
            } else {
                ActivityDeferral::QueueTimeout
            };
            assert!(
                matches!(result, Err(ActivityOutboundError::Deferred(reason)) if reason == expected)
            );
        }
        assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 0);
        let result: std::result::Result<Message, _> = client
            .send_activity_message(
                SendMessage::html(-11, Some(7), "callback rejected".to_string()),
                &CancellationToken::new(),
                |_| Err(anyhow::anyhow!("durable intent unavailable")),
            )
            .await;
        assert!(matches!(
            result,
            Err(ActivityOutboundError::NotDispatched(_))
        ));
        let after_callback_cancel = CancellationToken::new();
        let result = client
            .send_activity_message(
                SendMessage::html(-11, Some(7), "cancel after successful intent".into()),
                &after_callback_cancel,
                |_| {
                    count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    after_callback_cancel.cancel();
                    Ok(())
                },
            )
            .await;
        assert!(matches!(
            result,
            Err(ActivityOutboundError::Deferred(ActivityDeferral::Cancelled))
        ));
        assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(server.join().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn activity_started_http_timeout_stays_dispatched_without_replay() {
        use tokio::io::AsyncReadExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let api = format!("http://{}", listener.local_addr().unwrap());
        let (seen, started) = tokio::sync::oneshot::channel();
        let release = CancellationToken::new();
        let hold = release.clone();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            stream.read_exact(&mut [0u8; 1]).await.unwrap();
            seen.send(()).unwrap();
            hold.cancelled().await; // No response: receipt outcome is unknown.
            assert!(
                tokio::time::timeout(Duration::from_millis(10), listener.accept())
                    .await
                    .is_err()
            );
        });
        let client = TelegramClient::new("synthetic".into(), api);
        let request = tokio::spawn(async move {
            client
                .send_activity_message(
                    SendMessage::html(-11, Some(7), "started HTTP".into()),
                    &CancellationToken::new(),
                    |_| Ok(()),
                )
                .await
        });
        started.await.unwrap();
        tokio::time::pause();
        let result = request.await.unwrap();
        tokio::time::resume();
        assert!(matches!(result, Err(ActivityOutboundError::Dispatched(_))));
        release.cancel();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn activity_error_after_before_write_is_dispatched_and_not_retried() {
        let (api, server) = crate::telegram::tests::serve_api(vec![(
            502,
            serde_json::json!({"ok":false,"description":"synthetic uncertain transport"}),
        )]);
        let client = TelegramClient::new("synthetic".into(), api);
        let count = std::sync::atomic::AtomicUsize::new(0);
        let result = client
            .send_activity_message(
                SendMessage::html(-11, Some(7), "activity".to_string()),
                &CancellationToken::new(),
                |_| {
                    count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Ok(())
                },
            )
            .await;
        assert!(matches!(result, Err(ActivityOutboundError::Dispatched(_))));
        assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(server.join().unwrap().len(), 1);
    }
    #[tokio::test]
    async fn activity_positive_probe_uses_actual_http_status_and_exact_message_content_entities() {
        use serde_json::json;
        let good = json!({"ok":true,"result":{"message_id":11,"chat":{"id":-11,"type":"supergroup"},"message_thread_id":7,"text":"💬","entities":[{"type":"custom_emoji","offset":0,"length":2,"custom_emoji_id":"5240044552785515211"}]}});
        let mut cases = vec![
            (200, good.clone(), ActivityPresence::Present),
            (
                400,
                json!({"ok":false,"error_code":400,"description":"Bad Request: message is not modified"}),
                ActivityPresence::Present,
            ),
            (
                400,
                json!({"ok":false,"error_code":400,"description":"Bad Request: message to edit not found"}),
                ActivityPresence::Absent,
            ),
            (
                200,
                json!({"ok":true,"result":true}),
                ActivityPresence::Unknown,
            ),
            (
                200,
                json!("malformed Message body"),
                ActivityPresence::Unknown,
            ),
            (
                403,
                json!({"ok":false,"error_code":400,"description":"Bad Request: message is not modified"}),
                ActivityPresence::Unknown,
            ),
            (
                200,
                json!({"ok":false,"error_code":400,"description":"Bad Request: message to edit not found"}),
                ActivityPresence::Unknown,
            ),
            (
                400,
                json!({"ok":false,"error_code":403,"description":"Bad Request: message is not modified"}),
                ActivityPresence::Unknown,
            ),
            (
                400,
                json!({"ok":false,"description":"Bad Request: message is not modified"}),
                ActivityPresence::Unknown,
            ),
            (
                400,
                json!({"ok":false,"error_code":400,"description":"Bad Request: message can't be edited"}),
                ActivityPresence::Unknown,
            ),
            (
                502,
                json!({"ok":false,"error_code":400,"description":"Bad Request: message to edit not found"}),
                ActivityPresence::Unknown,
            ),
        ];
        for (field, value) in [
            ("message_id", json!(12)),
            ("chat", json!({"id":-11})),
            ("chat", json!({"id":-12,"type":"supergroup"})),
            ("message_thread_id", json!(8)),
            ("text", json!("wrong")),
            ("entities", json!([])),
            (
                "entities",
                json!([{"type":"custom_emoji","offset":0,"length":2,"custom_emoji_id":"wrong"}]),
            ),
        ] {
            let mut bad = good.clone();
            bad["result"][field] = value;
            cases.push((200, bad, ActivityPresence::Unknown));
        }
        for (status, response, expected) in cases {
            let (api, server) = crate::telegram::tests::serve_api(vec![(status, response)]);
            let client = TelegramClient::new("synthetic".into(), api);
            let result = client
                .probe_activity_message(
                    EditMessageText::html(-11, 11, ACTIVITY_WORKING_HTML.into()),
                    7,
                    &CancellationToken::new(),
                    |_| Ok(()),
                )
                .await;
            assert_eq!(result, expected);
            let calls = server.join().unwrap();
            assert_eq!(calls.len(), 1);
            assert!(calls[0].0.contains("editMessageText"));
            assert_eq!(calls[0].1["chat_id"], -11);
            assert_eq!(calls[0].1["message_id"], 11);
        }
        let (api, server) = crate::telegram::tests::serve_api(vec![]);
        server.join().unwrap();
        assert_eq!(
            TelegramClient::new("synthetic".into(), api)
                .probe_activity_message(
                    EditMessageText::html(-11, 11, ACTIVITY_WORKING_HTML.into()),
                    7,
                    &CancellationToken::new(),
                    |_| Ok(())
                )
                .await,
            ActivityPresence::Unknown
        );
    }
    #[tokio::test]
    async fn activity_probe_429_preserves_global_backoff_for_probe_and_final_send() {
        use serde_json::json;
        let http_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed = http_count.clone();
        let (api, server) = crate::telegram::tests::serve_api_before_reply(
            vec![
                (
                    429,
                    json!({"ok":false,"error_code":429,"description":"Too Many Requests","parameters":{"retry_after":60}}),
                ),
                (
                    200,
                    json!({"ok":true,"result":{"message_id":11,"chat":{"id":1,"type":"private"},"message_thread_id":2,"text":"💬","entities":[{"type":"custom_emoji","offset":0,"length":2,"custom_emoji_id":"5240044552785515211"}]}}),
                ),
                (
                    200,
                    json!({"ok":true,"result":{"message_id":12,"chat":{"id":2,"type":"private"},"text":"Useful final answer"}}),
                ),
            ],
            move |_| {
                observed.fetch_add(1, Ordering::SeqCst);
            },
        );
        let client = TelegramClient::new("synthetic".into(), api);
        let cancel = CancellationToken::new();
        let before = Instant::now();
        assert_eq!(
            client
                .probe_activity_message(
                    EditMessageText::html(1, 11, ACTIVITY_WORKING_HTML.into()),
                    2,
                    &cancel,
                    |_| Ok(())
                )
                .await,
            ActivityPresence::Unknown
        );
        {
            let state = client.outbound.state.lock().unwrap();
            let four_seconds = before + Duration::from_secs(4);
            let server_deadline = before + Duration::from_secs(60);
            assert!(state.rate.next_available_at(1, four_seconds) >= server_deadline);
            assert!(
                state.rate.next_available_at(2, four_seconds) >= server_deadline,
                "probe retry_after must reach the global limiter, including another chat's final answer"
            );
        }
        let dispatches = std::sync::atomic::AtomicUsize::new(0);
        let mut next_probe = Box::pin(client.probe_activity_message(
            EditMessageText::html(1, 11, ACTIVITY_WORKING_HTML.into()),
            2,
            &cancel,
            |_| {
                dispatches.fetch_add(1, Ordering::SeqCst);
                Ok(())
            },
        ));
        let mut final_send =
            Box::pin(client.send_message(SendMessage::html(2, None, "Useful final answer".into())));
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut next_probe)
                .await
                .is_err()
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut final_send)
                .await
                .is_err()
        );
        assert_eq!(dispatches.load(Ordering::SeqCst), 0);
        assert_eq!(
            http_count.load(Ordering::SeqCst),
            1,
            "neither waiter may start HTTP before the server deadline"
        );
        // Elapse only the recorded limiter deadline to keep this a bounded test.
        // All HTTP responses/receipts are real loopback IO, never fake-clock IO.
        {
            let mut state = client.outbound.state.lock().unwrap();
            state.rate.next_global_at = Some(Instant::now());
            state.rate.next_chat_at.insert(1, Instant::now());
        }
        client.outbound.changed.notify_waiters();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), next_probe)
                .await
                .unwrap(),
            ActivityPresence::Present
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), final_send)
                .await
                .unwrap()
                .unwrap()
                .message_id,
            12
        );
        assert_eq!(dispatches.load(Ordering::SeqCst), 1);
        let calls = server.join().unwrap();
        assert_eq!(calls.len(), 3);
        assert!(calls[0].0.contains("editMessageText"));
        assert!(calls[1].0.contains("editMessageText"));
        assert!(calls[2].0.contains("sendMessage"));
    }
}
