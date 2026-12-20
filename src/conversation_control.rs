//! Versioned broker-only catalog data. Never copy native private items to the result.
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::path::Path;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Request {
    pub version: u8,
    pub request_nonce: String,
    pub scope: String,
    pub kind: Kind,
    pub params: Params,
}
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    List,
    History,
    Attach,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Params {
    pub id: Option<String>,
    pub cursor: Option<String>,
    pub before: Option<String>,
    pub limit: Option<u32>,
}
impl Request {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.version == 1
                && !self.request_nonce.is_empty()
                && self.request_nonce.len() <= 128
                && self.scope.len() <= 64,
            "invalid control envelope"
        );
        for cursor in [&self.params.cursor, &self.params.before]
            .into_iter()
            .flatten()
        {
            ensure!(!cursor.is_empty() && cursor.len() <= 4096, "invalid cursor");
        }
        if matches!(self.kind, Kind::History | Kind::Attach) {
            let id = self.params.id.as_deref().unwrap_or("");
            // Full IDs, never native /use prefix or latest resolution.
            ensure!(
                uuid::Uuid::parse_str(id).is_ok() && id.len() == 36,
                "full thread ID required"
            );
        }
        match self.kind {
            Kind::List => ensure!(
                self.params.id.is_none()
                    && self.params.before.is_none()
                    && (1..=8).contains(&self.params.limit.unwrap_or(8)),
                "invalid list params"
            ),
            Kind::History => ensure!(
                self.params.cursor.is_none() && (1..=6).contains(&self.params.limit.unwrap_or(6)),
                "invalid history params"
            ),
            Kind::Attach => ensure!(
                self.params.cursor.is_none()
                    && self.params.before.is_none()
                    && self.params.limit.is_none(),
                "invalid attach params"
            ),
        }
        Ok(())
    }
}

pub fn list_params(cwd: &Path, cursor: Option<&str>, limit: u32, id: Option<&str>) -> Value {
    let mut params = json!({"currentAccountOnly":true,"cursor":cursor,"limit":limit,
        "sortKey":"updated_at","sortDirection":"desc","sourceKinds":["cli","vscode","exec","appServer"],
        "cwd":cwd,"archived":false});
    if let Some(id) = id {
        params["includedThreadIds"] = json!([id]);
    }
    params
}
pub fn status(thread: &Value) -> &'static str {
    match thread.pointer("/status/type").and_then(Value::as_str) {
        Some("idle") => "idle",
        Some("active") => "busy",
        // notLoaded is not evidence that an external writer is absent.
        _ => "unknown",
    }
}
pub fn attachable(thread: &Value) -> bool {
    matches!(
        thread.pointer("/status/type").and_then(Value::as_str),
        Some("idle" | "notLoaded")
    )
}
pub fn row(thread: &Value, attach_supported: bool) -> Result<Value> {
    let id = thread["id"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("missing thread ID"))?;
    let updated = thread["updatedAt"]
        .as_i64()
        .ok_or_else(|| anyhow::anyhow!("missing updatedAt"))?;
    let title = thread["name"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            thread["preview"]
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty() && *s != "Материалы пользователя")
        })
        .map(str::to_string)
        .unwrap_or_else(|| {
            thread["createdAt"]
                .as_i64()
                .and_then(|seconds| chrono::DateTime::from_timestamp(seconds, 0))
                .map(|date| format!("Новый чат · {}", date.format("%Y-%m-%d")))
                .unwrap_or_else(|| "Новый чат".into())
        });
    Ok(
        json!({"id":id,"title":title.chars().take(240).collect::<String>(),
        "updatedAt":updated.saturating_mul(1000),"cwd":thread["cwd"],"projectId":thread["projectId"],
        "status":status(thread),"canAttach":attach_supported && attachable(thread)}),
    )
}

/// The AppServer page is newest-turn-first; items inside a turn are chronological.
/// Bounded public excerpts are explicitly incomplete when any text/items are cut.
pub fn history(page: &Value, limit: usize) -> Result<Value> {
    let turns = page["data"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("missing turns"))?;
    let mut data = Vec::new();
    let mut partial = false;
    for turn in turns.iter().rev() {
        partial |= turn["itemsView"].as_str() != Some("full");
        let items = turn["items"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("missing items"))?;
        for item in items {
            let (role, text, unavailable) = match item["type"].as_str() {
                Some("userMessage") => {
                    let content = item["content"]
                        .as_array()
                        .ok_or_else(|| anyhow::anyhow!("missing user content"))?;
                    let text = content
                        .iter()
                        .filter(|c| c["type"] == "text")
                        .filter_map(|c| c["text"].as_str())
                        .collect::<Vec<_>>()
                        .join("\n");
                    ("user", text, content.iter().any(|c| c["type"] != "text"))
                }
                Some("agentMessage")
                    if item
                        .pointer("/moderation/moderated")
                        .and_then(Value::as_bool)
                        != Some(true) =>
                {
                    (
                        "assistant",
                        item["text"].as_str().unwrap_or("").to_string(),
                        false,
                    )
                }
                _ => continue,
            };
            if text.is_empty() && !unavailable {
                continue;
            }
            data.push(json!({"id":item["id"],"role":role,"text":text,"unavailableAttachments":unavailable}));
        }
    }
    if data.len() > limit {
        partial = true;
        data.drain(..data.len() - limit);
    }
    let mut budget = 12000usize;
    for item in data.iter_mut().rev() {
        let text = item["text"].as_str().unwrap_or("");
        let max_chars = budget.min(4000);
        partial |= text.chars().count() > max_chars;
        let excerpt = text.chars().take(max_chars).collect::<String>();
        budget = budget.saturating_sub(excerpt.chars().count());
        item["text"] = json!(excerpt);
    }
    let previous = page["nextCursor"].as_str();
    Ok(
        json!({"data":data,"previousCursor":previous,"complete":previous.is_none() && !partial,"partial":partial}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn catalog_placeholder_uses_creation_date_but_explicit_literal_name_wins() {
        let mut thread = json!({"id":"exact","updatedAt":1900000000,"createdAt":1797552000,"preview":"Материалы пользователя","status":{"type":"idle"}});
        let before = row(&thread, true).unwrap()["title"].clone();
        assert_eq!(before, "Новый чат · 2026-12-18");
        thread["updatedAt"] = json!(2000000000);
        assert_eq!(row(&thread, true).unwrap()["title"], before);
        thread["name"] = json!("Материалы пользователя");
        assert_eq!(
            row(&thread, true).unwrap()["title"],
            "Материалы пользователя"
        );
    }
    #[test]
    fn public_history_is_chronological_and_excludes_private_items() {
        let result=history(&json!({"data":[{"itemsView":"full","items":[{"type":"agentMessage","id":"a","text":"public"},{"type":"reasoning","text":"private"},{"type":"commandExecution","aggregatedOutput":"secret"}]},{"itemsView":"full","items":[{"type":"userMessage","id":"u","content":[{"type":"text","text":"hello"},{"type":"image","url":"private"}]}]}],"nextCursor":"older"}),6).unwrap();
        assert_eq!(result["data"][0]["role"], "user");
        assert_eq!(result["data"][0]["unavailableAttachments"], true);
        assert_eq!(result["data"][1]["text"], "public");
        assert_eq!(result["data"].as_array().unwrap().len(), 2);
        assert_eq!(result["complete"], false);
        assert!(!result.to_string().contains("private"));
    }
    #[test]
    fn unloaded_is_unknown_and_list_uses_account_and_source_filters() {
        assert_eq!(status(&json!({"status":{"type":"notLoaded"}})), "unknown");
        let params = list_params(Path::new("/fixture"), None, 8, Some("exact"));
        assert_eq!(params["currentAccountOnly"], true);
        assert_eq!(params["includedThreadIds"], json!(["exact"]));
        assert!(
            params["sourceKinds"]
                .as_array()
                .unwrap()
                .contains(&json!("appServer"))
        );
    }
    #[test]
    fn bounded_history_reports_partial_and_params_reject_prefixes() {
        let request:Request=serde_json::from_value(json!({"version":1,"requestNonce":"n","scope":"1:0","kind":"attach","params":{"id":"latest"}})).unwrap();
        assert!(request.validate().is_err());
        let page = json!({"data":[{"itemsView":"full","items":[{"type":"agentMessage","id":"a","text":"x".repeat(9000)}]}]});
        let result = history(&page, 6).unwrap();
        assert_eq!(result["partial"], true);
        assert_eq!(result["complete"], false);
        assert_eq!(result["data"][0]["text"].as_str().unwrap().len(), 4000);
    }
}
