//! Explicit broker protocol for the two private members of one native writer lane.
use crate::models::SessionKey;
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Identity {
    pub worker_id: String,
    pub account_id: String,
}

impl Identity {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            [&self.worker_id, &self.account_id].into_iter().all(|id| {
                !id.is_empty()
                    && id.len() <= 256
                    && !id.chars().any(|c| c.is_whitespace() || c.is_control())
            }),
            "invalid shared private installation identity"
        );
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Kind {
    Link,
    Status,
    Revoke,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Control {
    pub version: u8,
    pub request_nonce: String,
    pub owner_id: i64,
    pub worker_id: String,
    pub account_id: String,
    pub kind: Kind,
    pub link_id: String,
    pub source_scope: Option<String>,
    pub target_scope: Option<String>,
    pub target_actor_id: Option<i64>,
    pub expected_session_id: Option<i64>,
    pub expected_binding_epoch: Option<i64>,
    pub expected_thread_id: Option<String>,
}

impl Control {
    pub fn validate(&self) -> Result<Option<(SessionKey, SessionKey)>> {
        ensure!(
            self.version == 1 && self.owner_id > 0,
            "invalid private control"
        );
        check_id(&self.request_nonce)?;
        check_id(&self.link_id)?;
        if self.kind != Kind::Link {
            ensure!(
                self.source_scope.is_none()
                    && self.target_scope.is_none()
                    && self.target_actor_id.is_none()
                    && self.expected_session_id.is_none()
                    && self.expected_binding_epoch.is_none()
                    && self.expected_thread_id.is_none(),
                "link fields on private read or revoke"
            );
            return Ok(None);
        }
        let source = crate::group::scope(self.source_scope.as_deref().context("missing source")?)?;
        let target = crate::group::scope(self.target_scope.as_deref().context("missing target")?)?;
        ensure!(
            source.chat_id == self.owner_id
                && target.chat_id > 0
                && Some(target.chat_id) == self.target_actor_id
                && source.chat_id != target.chat_id
                && self.expected_session_id.is_some_and(|id| id > 0)
                && self.expected_binding_epoch.is_some_and(|epoch| epoch >= 0)
                && self
                    .expected_thread_id
                    .as_deref()
                    .is_some_and(|id| !id.is_empty() && id.len() <= 128),
            "invalid private link binding"
        );
        Ok(Some((source, target)))
    }

    pub fn verifies_installation(&self, identity: &Identity) -> bool {
        self.worker_id == identity.worker_id && self.account_id == identity.account_id
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Input {
    pub version: u8,
    pub link_id: String,
    pub worker_id: String,
    pub account_id: String,
    pub actor_id: i64,
    pub scope: String,
    pub session_id: i64,
    pub binding_epoch: i64,
    pub thread_id: String,
}

impl Input {
    pub fn validate(&self) -> Result<SessionKey> {
        check_id(&self.link_id)?;
        let key = crate::group::scope(&self.scope)?;
        ensure!(
            self.version == 1
                && self.actor_id > 0
                && self.actor_id == key.chat_id
                && self.session_id > 0
                && self.binding_epoch >= 0
                && !self.thread_id.is_empty()
                && self.thread_id.len() <= 128,
            "invalid shared private input"
        );
        Ok(key)
    }

    pub fn verifies_installation(&self, identity: &Identity) -> bool {
        self.worker_id == identity.worker_id && self.account_id == identity.account_id
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Output {
    #[serde(flatten)]
    pub input: Input,
    pub update_seq: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Receipt {
    pub status: Status,
    pub link_id: String,
    pub worker_id: String,
    pub account_id: String,
    pub owner_id: i64,
    pub source_scope: String,
    pub target_scope: String,
    pub target_actor_id: i64,
    pub source_session_id: i64,
    pub target_session_id: i64,
    pub source_binding_epoch: i64,
    pub target_binding_epoch: i64,
    pub thread_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Status {
    Linked,
    Revoked,
}

fn check_id(id: &str) -> Result<()> {
    ensure!(
        uuid::Uuid::parse_str(id).is_ok_and(|parsed| !parsed.is_nil() && parsed.to_string() == id),
        "invalid private control or link identifier"
    );
    Ok(())
}
