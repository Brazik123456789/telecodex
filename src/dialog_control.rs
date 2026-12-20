//! Narrow broker-issued dialog settings capability; never a slash/admin dispatcher.
use crate::models::SessionKey;
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Request {
    pub version: u8,
    pub request_nonce: String,
    pub owner_id: i64,
    pub actor_id: i64,
    pub scope: String,
    pub session_id: i64,
    pub binding_epoch: i64,
    pub group_epoch: i64,
    #[serde(deserialize_with = "nullable_thread")]
    pub thread_id: Option<String>,
    pub cwd: String,
    pub source: Source,
    pub kind: Kind,
    pub params: Params,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Source {
    pub real_update_id: i64,
    pub source_receipt: String,
    pub membership_revision: i64,
    pub received_at: i64,
    pub expires_at: i64,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Kind {
    ReadSettings,
    ReadModels,
    SetModel,
    SetEffort,
    ReadLimits,
}
impl Kind {
    pub fn mutation(self) -> bool {
        matches!(self, Self::SetModel | Self::SetEffort)
    }
}
// value is mandatory for a mutation, including an explicit JSON null (native default).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Params {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "revision_field"
    )]
    pub expected_revision: Option<i64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "value_field"
    )]
    pub value: Option<serde_json::Value>,
}
fn revision_field<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<i64>, D::Error> {
    Ok(Some(i64::deserialize(d)?))
}
fn value_field<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<serde_json::Value>, D::Error> {
    Ok(Some(serde_json::Value::deserialize(d)?))
}
fn nullable_thread<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    Option::<String>::deserialize(d)
}
impl Request {
    pub fn validate(&self, now: i64) -> Result<SessionKey> {
        let key = crate::group::scope(&self.scope)?;
        ensure!(
            self.version == 1
                && self.owner_id > 0
                && self.actor_id > 0
                && self.session_id > 0
                && self.binding_epoch >= 0
                && self.group_epoch >= 0
                && (key.chat_id < 0 || self.actor_id == self.owner_id),
            "invalid dialog authority"
        );
        ensure!(
            uuid::Uuid::parse_str(&self.request_nonce).is_ok()
                && uuid::Uuid::parse_str(&self.source.source_receipt).is_ok()
                && self.source.real_update_id > 0
                && self.source.membership_revision > 0
                && self.source.received_at > 0
                && self.source.received_at <= now
                && now < self.source.expires_at
                && self
                    .source
                    .expires_at
                    .checked_sub(self.source.received_at)
                    .is_some_and(|ttl| ttl <= 300_000),
            "invalid or expired dialog source"
        );
        ensure!(
            std::path::Path::new(&self.cwd).is_absolute()
                && self.cwd.len() <= 4096
                && self
                    .thread_id
                    .as_ref()
                    .is_none_or(|v| !v.is_empty() && v.len() <= 128),
            "invalid dialog binding"
        );
        if self.kind.mutation() {
            ensure!(
                self.params
                    .expected_revision
                    .is_some_and(|v| (0..i64::MAX).contains(&v)),
                "settings CAS required"
            );
            let value = self
                .params
                .value
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("setting value required"))?;
            ensure!(
                value.is_null()
                    || value.as_str().is_some_and(|v| !v.is_empty()
                        && v.len() <= 160
                        && v.chars()
                            .all(|c| c.is_ascii_alphanumeric() || "-_.:/".contains(c))),
                "invalid setting value"
            );
            if self.kind == Kind::SetEffort {
                ensure!(
                    value.is_null()
                        || matches!(
                            value.as_str(),
                            Some("none" | "minimal" | "low" | "medium" | "high" | "xhigh")
                        ),
                    "unsupported effort"
                );
            }
        } else {
            ensure!(
                self.params.expected_revision.is_none() && self.params.value.is_none(),
                "read cannot mutate settings"
            );
        }
        Ok(key)
    }
}

/// Canonical snapshot digest is a content identity, not an authorization signature.
pub fn digest(value: &serde_json::Value) -> String {
    use sha2::{Digest, Sha256};
    format!(
        "{:x}",
        Sha256::digest(crate::question_retention::canonical(value).as_bytes())
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn strict_capabilities_reject_admin_slash_private_members_expired_and_ambiguous_values() {
        let good = json!({"version":1,"requestNonce":uuid::Uuid::now_v7(),"ownerId":100,"actorId":200,"scope":"-100:7","sessionId":2,"bindingEpoch":0,"groupEpoch":1,"threadId":null,"cwd":"/fixture","source":{"realUpdateId":5,"sourceReceipt":uuid::Uuid::now_v7(),"membershipRevision":1,"receivedAt":1000,"expiresAt":2000},"kind":"setEffort","params":{"expectedRevision":0,"value":null}});
        assert!(
            serde_json::from_value::<Request>(good.clone())
                .unwrap()
                .validate(1500)
                .is_ok()
        );
        for (field, value) in [
            ("kind", json!("stop")),
            ("kind", json!("/model")),
            ("admin", json!(true)),
            ("params", json!({"value":"high"})),
            ("params", json!({"expectedRevision":null,"value":"high"})),
            ("params", json!({"expectedRevision":0})),
            ("params", json!({"expectedRevision":0,"value":true})),
        ] {
            let mut bad = good.clone();
            bad[field] = value;
            assert!(
                serde_json::from_value::<Request>(bad).map_or(true, |r| r.validate(1500).is_err())
            );
        }
        for kind in ["setModel", "setEffort"] {
            let mut value = good.clone();
            value["kind"] = json!(kind);
            assert!(
                serde_json::from_value::<Request>(value.clone())
                    .unwrap()
                    .validate(1500)
                    .is_ok()
            );
            value["params"].as_object_mut().unwrap().remove("value");
            assert!(
                serde_json::from_value::<Request>(value)
                    .unwrap()
                    .validate(1500)
                    .is_err()
            );
        }
        let mut missing = good.clone();
        missing.as_object_mut().unwrap().remove("threadId");
        assert!(serde_json::from_value::<Request>(missing).is_err());
        let mut bad = good.clone();
        bad["scope"] = json!("100:7");
        assert!(
            serde_json::from_value::<Request>(bad)
                .unwrap()
                .validate(1500)
                .is_err()
        );
        let request: Request = serde_json::from_value(good).unwrap();
        assert!(request.validate(2000).is_err());
        assert!(request.validate(999).is_err());
    }
}
