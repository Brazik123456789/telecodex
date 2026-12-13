//! Private native/broker contract. Never sent to direct Telegram or model input.
use anyhow::Result;
use serde::Serialize;
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, Serialize)]
pub struct ActivitySendProof {
    pub schema: u8,
    pub op_id: String,
    pub session_id: i64,
    pub turn_id: i64,
    pub native_instance_id: String,
    pub payload_sha256: String,
}

/// Canonical UTF-8 JSON with recursively sorted keys, independent of serde_json
/// feature unification. Only the exact public payload, never its private proof.
pub fn payload_sha256(payload: &impl Serialize) -> Result<String> {
    fn sorted(value: serde_json::Value) -> serde_json::Value {
        match value {
            serde_json::Value::Object(map) => {
                let mut entries: Vec<_> = map.into_iter().collect();
                entries.sort_by(|a, b| a.0.cmp(&b.0));
                serde_json::Value::Object(
                    entries
                        .into_iter()
                        .map(|(key, value)| (key, sorted(value)))
                        .collect(),
                )
            }
            serde_json::Value::Array(items) => {
                serde_json::Value::Array(items.into_iter().map(sorted).collect())
            }
            value => value,
        }
    }
    let value = sorted(serde_json::to_value(payload)?);
    Ok(format!("{:x}", Sha256::digest(serde_json::to_vec(&value)?)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn activity_payload_hash_is_canonical_public_utf8_json() {
        let payload =
            crate::telegram::SendMessage::html(-11, Some(7), "🖥 ChatGPT · работаю.".into());
        assert_eq!(
            payload_sha256(&payload).unwrap(),
            "34f5a4580a72cc4aaf8a9314701e3454d4423c666f0d8ff05a08dcf131eb3fe6"
        );
        let reordered: serde_json::Value=serde_json::from_str(r#"{"text":"🖥 ChatGPT · работаю.","parse_mode":"HTML","message_thread_id":7,"link_preview_options":{"is_disabled":true},"chat_id":-11}"#).unwrap();
        assert_eq!(
            payload_sha256(&payload).unwrap(),
            payload_sha256(&reordered).unwrap()
        );
    }
}
