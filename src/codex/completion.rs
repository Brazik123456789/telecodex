//! Bounded metadata reconciliation on the current app-server client, never a new model turn.
use serde_json::Value;
use std::collections::HashSet;
use tokio::time::{Duration, Instant};

pub(super) const GRACE: Duration = Duration::from_millis(400);
pub(super) const READ_TIMEOUT: Duration = Duration::from_secs(2);
pub(super) const PAGE_LIMIT: usize = 3;
const MAX_READS: usize = 3;
pub(super) struct Probe {
    pub turn: String,
    pub request: Option<u64>,
    pub deadline: Instant,
    pub cursor: Option<String>,
    pub terminal: Option<Value>,
    remaining: usize,
    seen: HashSet<String>,
}
impl Probe {
    pub fn new(turn: &str) -> Self {
        Self {
            turn: turn.into(),
            request: None,
            deadline: Instant::now() + GRACE,
            cursor: None,
            terminal: None,
            remaining: MAX_READS,
            seen: HashSet::new(),
        }
    }
    pub fn can_read(&self) -> bool {
        self.remaining > 0
    }
    pub fn sent(&mut self, id: u64) {
        self.remaining -= 1;
        self.request = Some(id);
        self.deadline = Instant::now() + READ_TIMEOUT;
    }
    pub fn retry(&mut self, cursor: Option<String>) -> bool {
        self.request = None;
        if !self.can_read() {
            return false;
        }
        if let Some(value) = &cursor {
            if value.is_empty() || value.len() > 4096 || !self.seen.insert(value.clone()) {
                return false;
            }
        }
        self.cursor = cursor;
        self.deadline = Instant::now() + GRACE;
        true
    }
}
#[derive(Debug, PartialEq)]
pub(super) enum Status {
    Completed,
    Failed,
    Cancelled,
    InProgress,
    Unknown,
}
pub(super) fn status(turn: &Value) -> Status {
    match turn.get("status").and_then(Value::as_str) {
        Some("completed") => Status::Completed,
        Some("failed") => Status::Failed,
        Some("interrupted" | "cancelled") => Status::Cancelled,
        Some("inProgress") => Status::InProgress,
        _ => Status::Unknown,
    }
}
pub(super) fn exact_terminal(thread: &str, active: Option<&str>, params: &Value) -> Option<Status> {
    if params.get("threadId").and_then(Value::as_str) != Some(thread) {
        return None;
    }
    let turn = params.get("turn")?;
    if active.is_none() || turn.get("id").and_then(Value::as_str) != active {
        return None;
    }
    match status(turn) {
        Status::Completed => Some(Status::Completed),
        Status::Failed => Some(Status::Failed),
        Status::Cancelled => Some(Status::Cancelled),
        _ => None,
    }
}
pub(super) fn selected_turn<'a>(thread: &str, turn: &str, page: &'a Value) -> Option<&'a Value> {
    if page
        .get("threadId")
        .is_some_and(|id| id.as_str() != Some(thread))
    {
        return None;
    }
    let rows = page.get("data")?.as_array()?;
    if rows.len() > PAGE_LIMIT {
        return None;
    }
    let mut matches = rows
        .iter()
        .filter(|row| row.get("id").and_then(Value::as_str) == Some(turn));
    let row = matches.next()?;
    if matches.next().is_some()
        || row
            .get("threadId")
            .is_some_and(|id| id.as_str() != Some(thread))
    {
        return None;
    }
    Some(row)
}
pub(super) fn work(thread: &str, active: Option<&str>, method: &str, params: &Value) -> bool {
    if active.is_none() || params.get("threadId").and_then(Value::as_str) != Some(thread) {
        return false;
    }
    if method == "thread/status/changed" {
        return params.pointer("/status/type").and_then(Value::as_str) == Some("active");
    }
    if method == "turn/started" {
        return params.pointer("/turn/id").and_then(Value::as_str) == active;
    }
    if params.get("turnId").and_then(Value::as_str) != active {
        return false;
    }
    if method == "item/completed"
        && params.pointer("/item/type").and_then(Value::as_str) == Some("agentMessage")
    {
        return params.pointer("/item/phase").and_then(Value::as_str) == Some("commentary");
    }
    method.starts_with("item/")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn exact_current_status_only_proof_rejects_foreign_missing_and_nonterminal() {
        for (thread, id, status, expected) in [
            ("thread", "turn", "completed", Some(Status::Completed)),
            ("foreign", "turn", "completed", None),
            ("thread", "old", "completed", None),
            ("thread", "turn", "inProgress", None),
            ("thread", "turn", "unknown", None),
            ("thread", "turn", "failed", Some(Status::Failed)),
            ("thread", "turn", "interrupted", Some(Status::Cancelled)),
        ] {
            assert_eq!(
                exact_terminal(
                    "thread",
                    Some("turn"),
                    &json!({"threadId":thread,"turn":{"id":id,"status":status}})
                ),
                expected
            );
        }
        assert_eq!(
            exact_terminal(
                "thread",
                Some("turn"),
                &json!({"turn":{"id":"turn","status":"completed"}})
            ),
            None
        );
        assert_eq!(
            exact_terminal(
                "thread",
                None,
                &json!({"threadId":"thread","turn":{"id":"turn","status":"completed"}})
            ),
            None
        );
    }
    #[test]
    fn bounded_status_page_and_current_id_do_not_use_items_or_history_as_success() {
        let page =
            json!({"data":[{"id":"turn","status":"completed","items":[],"itemsView":"notLoaded"}]});
        assert_eq!(
            status(selected_turn("thread", "turn", &page).unwrap()),
            Status::Completed
        );
        for page in [
            json!({"threadId":"foreign","data":[{"id":"turn","status":"completed"}]}),
            json!({"data":[{"id":"foreign","status":"completed"}]}),
            json!({"data":[{"id":"turn","status":"completed"},{"id":"turn","status":"completed"}]}),
            json!({"data":[{"id":"turn","threadId":"foreign","status":"completed"}]}),
            json!({"data":[{},{},{},{"id":"turn","status":"completed"}]}),
        ] {
            assert!(selected_turn("thread", "turn", &page).is_none());
        }
    }
    #[tokio::test]
    async fn probe_has_three_request_budget_and_detects_cursor_cycles() {
        let mut p = Probe::new("turn");
        for id in 1..=3 {
            assert!(p.can_read());
            p.sent(id);
            assert_eq!(p.request, Some(id));
            if id < 3 {
                assert!(p.retry(Some(format!("page{id}"))));
            }
        }
        assert!(!p.can_read());
        assert!(!p.retry(None));
        let mut p = Probe::new("turn");
        p.sent(1);
        assert!(p.retry(Some("cursor".into())));
        p.sent(2);
        assert!(!p.retry(Some("cursor".into())));
    }
    #[test]
    fn only_scoped_work_invalidates_idle_proof() {
        assert!(work(
            "thread",
            Some("turn"),
            "item/started",
            &json!({"threadId":"thread","turnId":"turn","item":{"type":"reasoning"}})
        ));
        assert!(!work(
            "thread",
            Some("turn"),
            "item/started",
            &json!({"threadId":"foreign","turnId":"turn"})
        ));
        assert!(!work(
            "thread",
            Some("turn"),
            "item/completed",
            &json!({"threadId":"thread","turnId":"turn","item":{"type":"agentMessage","text":"final"}})
        ));
    }
}
