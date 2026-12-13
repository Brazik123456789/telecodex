//! Private trusted-broker retention controls. None of these proofs are model input.
use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Issuer {
    pub installation: String,
    pub worker: String,
    pub provider: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Status {
    VerifiedTarget,
    NativeConfirmed,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Stage {
    Enqueue,
    ProviderWrite,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DispatchKind {
    Start,
    Steer,
    Answers,
}
pub struct Submission {
    pub stage: Stage,
    pub kind: DispatchKind,
    pub dispatch: Option<Dispatch>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Dispatch {
    pub local_turn_id: i64,
    pub expected_target_thread: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChainEdge {
    pub cutover_id: i64,
    pub source_provider_epoch: String,
    pub target_provider_epoch: String,
    pub source_thread: String,
    pub target_thread: String,
    pub checkpoint_sha256: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BindingRequest {
    pub schema: u8,
    pub purpose: String,
    pub session_id: i64,
    pub owner_id: i64,
    pub chat_id: i64,
    pub topic_id: i64,
    pub source_thread: String,
    pub target_thread: String,
    pub source_binding_epoch: i64,
    pub manual_generation: i64,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfirmRequest {
    pub schema: u8,
    pub purpose: String,
    pub transition_id: String,
    pub native_edge_id: i64,
    pub session_id: i64,
    pub target_binding_epoch: i64,
    pub manual_generation: i64,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BindingProof {
    pub schema: u8,
    pub purpose: String,
    pub status: Status,
    pub issuer: Issuer,
    pub transition_id: String,
    pub native_edge_id: Option<i64>,
    pub session_id: i64,
    pub owner_id: i64,
    pub chat_id: i64,
    pub topic_id: i64,
    pub manual_generation: i64,
    pub source_binding_epoch: i64,
    pub target_binding_epoch: i64,
    pub source_thread: String,
    pub target_thread: String,
    pub source_provider_epoch: String,
    pub target_provider_epoch: String,
    pub chain: Vec<ChainEdge>,
    pub chain_sha256: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AnswerRequest {
    pub schema: u8,
    pub purpose: String,
    pub stage: Stage,
    pub dispatch_kind: DispatchKind,
    pub request_key: String,
    pub question_id: String,
    pub original_message_id: i64,
    pub original_answer_update_id: i64,
    pub session_id: i64,
    pub owner_id: i64,
    pub chat_id: i64,
    pub topic_id: i64,
    pub origin_binding_epoch: i64,
    pub current_binding_epoch: i64,
    pub manual_generation: i64,
    pub origin_thread: String,
    pub current_thread: String,
    pub normalized_answer_sha256: String,
    pub answer_set_sha256: Option<String>,
    pub dispatch: Option<Dispatch>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlValidity {
    pub schema: u8,
    pub kind: String,
    pub manual_generation: i64,
    pub expires_at: Option<i64>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum AnswerSource {
    DirectText {
        message_id: i64,
        #[serde(flatten)]
        receipt: SourceReceipt,
    },
    CompleteAsr {
        message_id: i64,
        #[serde(flatten)]
        receipt: SourceReceipt,
    },
    CallbackOption {
        callback_query_id: String,
        question_message_id: i64,
        option_index: usize,
        rawcanonicaloption_label_sha256: String,
        source_receipt_hash: String,
        callback_data_sha256: String,
        question_revision: u32,
        #[serde(flatten)]
        receipt: SourceReceipt,
    },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceReceipt {
    pub real_update_id: i64,
    pub virtual_update_id: i64,
    pub sidecar_sha256: String,
    pub received_at: i64,
    pub expires_at: i64,
    pub normalized_answer_sha256: String,
}
impl AnswerSource {
    pub fn receipt(&self) -> &SourceReceipt {
        match self {
            Self::DirectText { receipt, .. }
            | Self::CompleteAsr { receipt, .. }
            | Self::CallbackOption { receipt, .. } => receipt,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AnswerProof {
    pub schema: u8,
    pub purpose: String,
    pub stage: Stage,
    pub dispatch_kind: DispatchKind,
    pub status: Status,
    pub issuer: Issuer,
    pub grant_id: String,
    pub transition_id: Option<String>,
    pub request_key: String,
    pub question_id: String,
    pub original_message_id: i64,
    pub original_answer_update_id: i64,
    pub session_id: i64,
    pub owner_id: i64,
    pub chat_id: i64,
    pub topic_id: i64,
    pub origin_binding_epoch: i64,
    pub current_binding_epoch: i64,
    pub manual_generation: i64,
    pub origin_thread: String,
    pub current_thread: String,
    pub target_binding_epoch: i64,
    pub target_thread: String,
    pub source_provider_epoch: String,
    pub target_provider_epoch: String,
    pub chain: Vec<ChainEdge>,
    pub chain_sha256: String,
    pub origin_sha256: String,
    pub normalized_answer_sha256: String,
    pub answer_set_sha256: Option<String>,
    pub dispatch: Option<Dispatch>,
    pub control_validity: ControlValidity,
    pub answer_source: AnswerSource,
    pub qualified_shim_recheck: bool,
}

/// Rust string byte order is Unicode scalar/UTF8 order, unlike JS UTF16 sort.
pub fn canonical(value: &Value) -> String {
    match value {
        Value::Array(values) => format!(
            "[{}]",
            values.iter().map(canonical).collect::<Vec<_>>().join(",")
        ),
        Value::Object(object) => {
            let mut keys = object.keys().collect::<Vec<_>>();
            keys.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
            format!(
                "{{{}}}",
                keys.into_iter()
                    .map(|k| format!(
                        "{}:{}",
                        serde_json::to_string(k).expect("JSON key"),
                        canonical(&object[k])
                    ))
                    .collect::<Vec<_>>()
                    .join(",")
            )
        }
        _ => serde_json::to_string(value).expect("JSON primitive"),
    }
}
pub fn text_hash(value: &str) -> String {
    format!("{:x}", Sha256::digest(value.as_bytes()))
}
pub fn value_hash(value: &Value) -> String {
    text_hash(&canonical(value))
}
pub fn hash_valid(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}
fn id_valid(value: &str) -> bool {
    !value.is_empty() && value.len() <= 2048 && !value.chars().any(char::is_control)
}
fn epoch_valid(value: &str) -> bool {
    uuid::Uuid::parse_str(value).is_ok_and(|id| id.to_string() == value)
}
pub fn validate_chain(
    edges: &[ChainEdge],
    source_epoch: &str,
    target_epoch: &str,
    source_thread: &str,
    target_thread: &str,
    digest: &str,
) -> Result<()> {
    if edges.len() > 4096
        || !epoch_valid(source_epoch)
        || !epoch_valid(target_epoch)
        || !id_valid(source_thread)
        || !id_valid(target_thread)
        || value_hash(&serde_json::to_value(edges)?) != digest
    {
        bail!("retention chain format unavailable");
    }
    let (mut epoch, mut thread, mut cutover) = (source_epoch, source_thread, 0);
    for edge in edges {
        if edge.cutover_id <= cutover
            || edge.source_provider_epoch != epoch
            || edge.source_thread != thread
            || !epoch_valid(&edge.target_provider_epoch)
            || !id_valid(&edge.target_thread)
            || !hash_valid(&edge.checkpoint_sha256)
            || edge.source_provider_epoch == edge.target_provider_epoch
        {
            bail!("retention chain is not contiguous");
        }
        epoch = &edge.target_provider_epoch;
        thread = &edge.target_thread;
        cutover = edge.cutover_id;
    }
    if epoch != target_epoch || thread != target_thread {
        bail!("retention target does not match chain");
    }
    Ok(())
}
impl BindingProof {
    pub fn validate_prepare(&self, request: &BindingRequest, issuer: &Issuer) -> Result<()> {
        if self.schema != 1
            || self.purpose != "prepare_binding"
            || self.status != Status::VerifiedTarget
            || &self.issuer != issuer
            || !id_valid(&self.transition_id)
            || self.native_edge_id.is_some()
            || self.session_id != request.session_id
            || self.owner_id != request.owner_id
            || self.chat_id != request.chat_id
            || self.topic_id != request.topic_id
            || self.manual_generation != request.manual_generation
            || self.source_binding_epoch != request.source_binding_epoch
            || self.target_binding_epoch
                != request
                    .source_binding_epoch
                    .checked_add(1)
                    .ok_or_else(|| anyhow::anyhow!("binding overflow"))?
            || self.source_thread != request.source_thread
            || self.target_thread != request.target_thread
            || self.source_thread == self.target_thread
            || self.chain.is_empty()
        {
            bail!("retention binding proof mismatch");
        }
        validate_chain(
            &self.chain,
            &self.source_provider_epoch,
            &self.target_provider_epoch,
            &self.source_thread,
            &self.target_thread,
            &self.chain_sha256,
        )
    }
    pub fn validate_confirm(&self, prepared: &Self, edge: i64) -> Result<()> {
        let mut expected = prepared.clone();
        expected.purpose = "confirm_binding".into();
        expected.status = Status::NativeConfirmed;
        expected.native_edge_id = Some(edge);
        if self != &expected {
            bail!("retention binding confirmation mismatch");
        }
        Ok(())
    }
}
impl AnswerProof {
    pub fn validate(
        &self,
        request: &AnswerRequest,
        issuer: &Issuer,
        origin_hash: &str,
        now: i64,
    ) -> Result<()> {
        if self.schema != 1
            || self.purpose != "answer"
            || &self.issuer != issuer
            || self.stage != request.stage
            || self.dispatch_kind != request.dispatch_kind
            || !id_valid(&self.grant_id)
            || self.request_key != request.request_key
            || self.question_id != request.question_id
            || self.original_message_id != request.original_message_id
            || self.original_answer_update_id != request.original_answer_update_id
            || self.session_id != request.session_id
            || self.owner_id != request.owner_id
            || self.chat_id != request.chat_id
            || self.topic_id != request.topic_id
            || self.origin_binding_epoch != request.origin_binding_epoch
            || self.current_binding_epoch != request.current_binding_epoch
            || self.manual_generation != request.manual_generation
            || self.origin_thread != request.origin_thread
            || self.current_thread != request.current_thread
            || self.origin_sha256 != origin_hash
            || self.normalized_answer_sha256 != request.normalized_answer_sha256
            || self.answer_set_sha256 != request.answer_set_sha256
            || self.dispatch != request.dispatch
            || !self.qualified_shim_recheck
        {
            bail!("retention answer proof mismatch");
        }
        if self.control_validity.schema != 1
            || self.control_validity.kind != "durable-text"
            || self.control_validity.manual_generation != self.manual_generation
            || self.control_validity.expires_at.is_some()
        {
            bail!("retention control validity unavailable");
        }
        let source = self.answer_source.receipt();
        if source.real_update_id < 0
            || source.virtual_update_id != self.original_answer_update_id
            || !hash_valid(&source.sidecar_sha256)
            || source.received_at > now
            || source.expires_at <= now
            || source.expires_at <= source.received_at
            || source.normalized_answer_sha256 != self.normalized_answer_sha256
        {
            bail!("fresh retention answer source unavailable");
        }
        if self.target_thread == self.current_thread {
            if self.target_binding_epoch != self.current_binding_epoch
                || self.status != Status::NativeConfirmed
            {
                bail!("retention current binding not confirmed");
            }
        } else if self.stage != Stage::Enqueue
            || self.status != Status::VerifiedTarget
            || self.target_binding_epoch
                != self
                    .current_binding_epoch
                    .checked_add(1)
                    .ok_or_else(|| anyhow::anyhow!("binding overflow"))?
        {
            bail!("retention pending binding unavailable");
        }
        if self.stage == Stage::ProviderWrite
            && (self.answer_set_sha256.is_none()
                || self.dispatch.is_none()
                || self.status != Status::NativeConfirmed)
        {
            bail!("retention provider write not confirmed");
        }
        validate_chain(
            &self.chain,
            &self.source_provider_epoch,
            &self.target_provider_epoch,
            &self.origin_thread,
            &self.target_thread,
            &self.chain_sha256,
        )
    }
}

impl AnswerProof {
    pub fn validate_source(
        &self,
        set: &crate::store::questions::QuestionSet,
        index: usize,
        value: &str,
        payload: &Value,
    ) -> Result<()> {
        let question = set
            .request
            .questions
            .get(index)
            .ok_or_else(|| anyhow::anyhow!("missing canonical question"))?;
        match &self.answer_source {
            AnswerSource::DirectText { message_id, .. }
            | AnswerSource::CompleteAsr { message_id, .. } => {
                let m = payload
                    .get("message")
                    .ok_or_else(|| anyhow::anyhow!("fresh message unavailable"))?;
                if *message_id <= 0
                    || *message_id == self.original_message_id
                    || m.get("message_id").and_then(Value::as_i64) != Some(*message_id)
                    || m.pointer("/from/id").and_then(Value::as_i64) != Some(set.owner)
                    || m.pointer("/chat/id").and_then(Value::as_i64) != Some(set.key.chat_id)
                    || m.get("message_thread_id")
                        .and_then(Value::as_i64)
                        .unwrap_or(0)
                        != set.key.thread_id
                    || m.pointer("/reply_to_message/message_id")
                        .and_then(Value::as_i64)
                        != Some(self.original_message_id)
                    || m.get("text").and_then(Value::as_str).map(str::trim) != Some(value)
                {
                    bail!("fresh answer message does not match canonical native ingress");
                }
            }
            AnswerSource::CallbackOption {
                callback_query_id,
                question_message_id,
                option_index,
                rawcanonicaloption_label_sha256,
                source_receipt_hash,
                callback_data_sha256,
                question_revision,
                ..
            } => {
                let callback = payload
                    .get("callback_query")
                    .ok_or_else(|| anyhow::anyhow!("fresh callback unavailable"))?;
                let option = question
                    .options
                    .as_ref()
                    .and_then(|v| v.get(*option_index))
                    .ok_or_else(|| anyhow::anyhow!("canonical option unavailable"))?;
                let data = format!("q2:{}:{index}:{option_index}", set.token);
                if callback.get("id").and_then(Value::as_str) != Some(callback_query_id)
                    || callback.pointer("/from/id").and_then(Value::as_i64) != Some(set.owner)
                    || callback.pointer("/message/chat/id").and_then(Value::as_i64)
                        != Some(set.key.chat_id)
                    || callback
                        .pointer("/message/message_thread_id")
                        .and_then(Value::as_i64)
                        .unwrap_or(0)
                        != set.key.thread_id
                    || callback
                        .pointer("/message/message_id")
                        .and_then(Value::as_i64)
                        != Some(*question_message_id)
                    || *question_message_id != self.original_message_id
                    || callback.get("data").and_then(Value::as_str) != Some(data.as_str())
                    || text_hash(&data) != *callback_data_sha256
                    || text_hash(&option.label) != *rawcanonicaloption_label_sha256
                    || option.label.trim() != value
                    || *question_revision != 1
                    || !hash_valid(source_receipt_hash)
                {
                    bail!("fresh callback does not match canonical native option");
                }
            }
        }
        if payload.get("update_id").and_then(Value::as_i64) != Some(self.original_answer_update_id)
        {
            bail!("virtual answer ingress mismatch");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn canonical_unicode_and_native_trim_are_versioned() {
        let value = serde_json::json!({"𐀀":1,"\u{e000}":2,"a":["é","e\u{301}"]});
        assert_eq!(
            canonical(&value),
            "{\"a\":[\"é\",\"é\"],\"\u{e000}\":2,\"𐀀\":1}"
        );
        assert_eq!("\u{85}yes\u{85}".trim(), "yes");
        assert_eq!("\u{feff}yes\u{feff}".trim(), "\u{feff}yes\u{feff}");
        assert_ne!(text_hash("é"), text_hash("e\u{301}"));
    }
    #[test]
    fn callback_source_roundtrips_without_a_fabricated_answer_message() {
        let value = serde_json::json!({"kind":"callback_option","callback_query_id":"fresh","question_message_id":500,"option_index":0,"rawcanonicaloption_label_sha256":"a".repeat(64),"source_receipt_hash":"b".repeat(64),"callback_data_sha256":"c".repeat(64),"question_revision":1,"real_update_id":42,"virtual_update_id":7,"sidecar_sha256":"d".repeat(64),"received_at":100,"expires_at":200,"normalized_answer_sha256":"e".repeat(64)});
        let source: AnswerSource = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(serde_json::to_value(&source).unwrap(), value);
        assert_eq!(source.receipt().virtual_update_id, 7);
    }
}
