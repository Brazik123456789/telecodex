//! Opt-in root-issued group material authority. No Telegram member gains a user role.
use crate::models::SessionKey;
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

pub fn scope(value: &str) -> Result<SessionKey> {
    let (chat, topic) = value
        .split_once(':')
        .ok_or_else(|| anyhow::anyhow!("invalid group scope"))?;
    let key = SessionKey {
        chat_id: chat.parse()?,
        thread_id: topic.parse()?,
    };
    ensure!(
        key.chat_id != 0
            && key.thread_id >= 0
            && value == format!("{}:{}", key.chat_id, key.thread_id),
        "invalid scope"
    );
    Ok(key)
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Input {
    pub version: u8,
    pub grant_id: String,
    pub owner_id: i64,
    pub author_id: i64,
    pub scope: String,
    pub binding_epoch: i64,
    pub policy_version: i64,
    pub material_receipt: String,
}
impl Input {
    pub fn validate(&self) -> Result<SessionKey> {
        let key = scope(&self.scope)?;
        ensure!(
            self.version == 1
                && key.chat_id < 0
                && self.owner_id > 0
                && self.author_id > 0
                && self.binding_epoch > 0
                && self.policy_version > 0,
            "invalid group authority"
        );
        ensure!(
            uuid::Uuid::parse_str(&self.grant_id).is_ok()
                && uuid::Uuid::parse_str(&self.material_receipt).is_ok(),
            "invalid group receipt"
        );
        Ok(key)
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Control {
    pub version: u8,
    pub request_nonce: String,
    pub owner_id: i64,
    pub kind: String,
    pub params: Params,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Params {
    pub scope: Option<String>,
    pub id: Option<String>,
    pub source_scope: Option<String>,
    pub target_scope: Option<String>,
    pub expected_session_id: Option<i64>,
    pub expected_binding_epoch: Option<i64>,
    pub transfer_id: Option<String>,
    pub link_id: Option<String>,
    pub expected_target_session_id: Option<i64>,
    pub expected_target_binding_epoch: Option<i64>,
    pub expected_group_epoch: Option<i64>,
    pub expected_thread_id: Option<String>,
    pub expected_cwd: Option<String>,
}
impl Control {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.version == 1
                && self.owner_id > 0
                && uuid::Uuid::parse_str(&self.request_nonce).is_ok(),
            "invalid group control"
        );
        ensure!(
            matches!(
                self.kind.as_str(),
                "bindGroup"
                    | "newGroup"
                    | "session"
                    | "transfer"
                    | "transferStatus"
                    | "linkShared"
                    | "sharedStatus"
                    | "sharedSession"
            ),
            "unsupported group control"
        );
        if matches!(self.kind.as_str(), "transfer" | "transferStatus") {
            ensure!(
                uuid::Uuid::parse_str(self.params.transfer_id.as_deref().unwrap_or("")).is_ok(),
                "invalid transfer ID"
            );
        }
        if matches!(self.kind.as_str(), "linkShared" | "sharedStatus") {
            ensure!(
                uuid::Uuid::parse_str(self.params.link_id.as_deref().unwrap_or("")).is_ok(),
                "invalid link ID"
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn strict_group_protocol_rejects_ambiguous_scopes_unknown_fields_and_invalid_grants() {
        for value in ["1", "0:0", "-1:-1", "-1:00", "-1:0:1"] {
            assert!(scope(value).is_err());
        }
        let good = serde_json::json!({"version":1,"grantId":uuid::Uuid::now_v7(),"ownerId":100,"authorId":200,"scope":"-100:0","bindingEpoch":1,"policyVersion":1,"materialReceipt":uuid::Uuid::now_v7()});
        assert_eq!(
            serde_json::from_value::<Input>(good.clone())
                .unwrap()
                .validate()
                .unwrap(),
            SessionKey::new(-100, None)
        );
        for (field, value) in [
            ("ownerId", serde_json::json!(0)),
            ("authorId", serde_json::json!(-1)),
            ("bindingEpoch", serde_json::json!(0)),
            ("policyVersion", serde_json::json!(0)),
            ("grantId", serde_json::json!("bad")),
            ("scope", serde_json::json!("100:0")),
        ] {
            let mut bad = good.clone();
            bad[field] = value;
            assert!(
                serde_json::from_value::<Input>(bad)
                    .unwrap()
                    .validate()
                    .is_err()
            );
        }
        let mut bad = good;
        bad["admin"] = true.into();
        assert!(serde_json::from_value::<Input>(bad).is_err());
    }
}
