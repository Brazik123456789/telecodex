//! Owner withdrawal is scoped to one current local turn, never a replay permission.
use super::*;
type StopBoundaryRow = (i64, Option<String>, Option<String>, Option<String>);
impl Store {
    pub(super) fn init_owner_stop_schema(&self) -> Result<()> {
        self.conn.lock().expect("store mutex poisoned").execute_batch("CREATE TABLE IF NOT EXISTS owner_stop_intents(turn_id INTEGER PRIMARY KEY,session_id INTEGER NOT NULL,owner INTEGER NOT NULL,chat_id INTEGER NOT NULL,topic INTEGER NOT NULL,stop_update INTEGER NOT NULL,thread TEXT,requested_at TEXT NOT NULL,provider_turn TEXT,terminal_at TEXT,quiesced_at TEXT,terminal_status TEXT);")?;
        let conn = self.conn.lock().expect("store mutex poisoned");
        let fields = conn
            .prepare("PRAGMA table_info(owner_stop_intents)")?
            .query_map([], |r| r.get::<_, String>(1))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if !fields.iter().any(|name| name == "terminal_status") {
            conn.execute_batch("ALTER TABLE owner_stop_intents ADD COLUMN terminal_status TEXT")?;
        }
        Ok(())
    }
    pub fn is_session_owner(&self, key: SessionKey, owner: i64) -> Result<bool> {
        Ok(self
            .conn
            .lock()
            .expect("store mutex poisoned")
            .query_row(
                "SELECT creator_user_id=?3 FROM sessions WHERE chat_id=?1 AND thread_id=?2",
                params![key.chat_id, key.thread_id, owner],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or(false))
    }
    pub fn record_owner_stop(&self, key: SessionKey, owner: i64, update: i64) -> Result<i64> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        let rows=conn.prepare("SELECT t.id,s.id,s.codex_thread_id FROM turns t JOIN sessions s ON s.id=t.session_id WHERE s.chat_id=?1 AND s.thread_id=?2 AND s.creator_user_id=?3 AND t.status='running'")?.query_map(params![key.chat_id,key.thread_id,owner],|r|Ok((r.get::<_,i64>(0)?,r.get::<_,i64>(1)?,r.get::<_,Option<String>>(2)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
        anyhow::ensure!(rows.len() == 1, "unique owner active turn required");
        let payload: String = conn.query_row(
            "SELECT payload_json FROM incoming_updates WHERE update_id=?1",
            [update],
            |r| r.get(0),
        )?;
        let value: serde_json::Value = serde_json::from_str(&payload)?;
        let m = &value["message"];
        anyhow::ensure!(
            m["from"]["id"].as_i64() == Some(owner)
                && m["chat"]["id"].as_i64() == Some(key.chat_id)
                && m["message_thread_id"].as_i64().unwrap_or(0) == key.thread_id
                && m["text"]
                    .as_str()
                    .and_then(|s| s.split_whitespace().next())
                    .and_then(|s| s.split('@').next())
                    == Some("/stop"),
            "owner stop input mismatch"
        );
        conn.execute("INSERT OR IGNORE INTO owner_stop_intents(turn_id,session_id,owner,chat_id,topic,stop_update,thread,requested_at) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",params![rows[0].0,rows[0].1,owner,key.chat_id,key.thread_id,update,rows[0].2,now_string()])?;
        Ok(rows[0].0)
    }
    pub fn record_owner_stop_terminal(
        &self,
        local: i64,
        thread: &str,
        turn: &str,
        status: &str,
    ) -> Result<()> {
        anyhow::ensure!(
            matches!(status, "completed" | "failed" | "cancelled"),
            "known exact terminal required"
        );
        self.conn.lock().expect("store mutex poisoned").execute("UPDATE owner_stop_intents SET provider_turn=?3,terminal_at=?4,terminal_status=?5 WHERE turn_id=?1 AND thread=?2 AND provider_turn IS NULL",params![local,thread,turn,now_string(),status])?;
        Ok(())
    }
    pub fn record_owner_stop_quiesced(&self, local: i64) -> Result<()> {
        self.conn.lock().expect("store mutex poisoned").execute(
            "UPDATE owner_stop_intents SET quiesced_at=?2 WHERE turn_id=?1 AND quiesced_at IS NULL",
            params![local, now_string()],
        )?;
        Ok(())
    }
    pub fn owner_stop_state(&self, local: i64) -> Result<Option<String>> {
        Ok(self.conn.lock().expect("store mutex poisoned").query_row("SELECT CASE WHEN provider_turn IS NOT NULL AND quiesced_at IS NOT NULL THEN terminal_status ELSE 'unknown' END FROM owner_stop_intents WHERE turn_id=?1",[local],|r|r.get(0)).optional()?)
    }
    pub fn owner_stop_fresh_input(&self, session: i64, update: Option<i64>) -> Result<()> {
        let stop:Option<i64>=self.conn.lock().expect("store mutex poisoned").query_row("SELECT stop_update FROM owner_stop_intents WHERE session_id=?1 ORDER BY turn_id DESC LIMIT 1",[session],|r|r.get(0)).optional()?;
        if let Some(stop) = stop {
            anyhow::ensure!(
                update.is_some_and(|id| id > stop),
                "Pre-stop queued input is withdrawn; only a fresh post-stop prompt may run"
            );
        }
        Ok(())
    }
    pub fn owner_stop_note(&self, session: i64) -> Result<Option<String>> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        let row:Option<StopBoundaryRow>=conn.query_row("SELECT turn_id,provider_turn,quiesced_at,terminal_status FROM owner_stop_intents WHERE session_id=?1 ORDER BY turn_id DESC LIMIT 1",[session],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
        if let Some((turn, terminal, closed, status)) = row {
            anyhow::ensure!(
                terminal.is_some()
                    && closed.is_some()
                    && matches!(
                        status.as_deref(),
                        Some("completed" | "failed" | "cancelled")
                    ),
                "Previous owner stop is unconfirmed; fresh request held without replay"
            );
            return Ok(Some(format!(
                "The owner withdrew the previous task (local turn {turn}). Treat this input as a NEW task in the same conversation. Do not automatically continue, retry or replay the withdrawn task or its tools/actions. Preserve history; cancellation does not roll back side effects. Follow only the current new request."
            )));
        }
        Ok(None)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn stop_is_owner_scoped_idempotent_and_requires_exact_terminal_plus_quiescence() {
        let dir = tempfile::tempdir().unwrap();
        let defaults = SessionDefaults {
            cwd: dir.path().into(),
            model: None,
            reasoning_effort: None,
            session_prompt: None,
            sandbox_mode: "read-only".into(),
            approval_policy: "never".into(),
            search_mode: SearchMode::Disabled,
            add_dirs: vec![],
        };
        let store = Store::open(&dir.path().join("db"), &[100], &defaults).unwrap();
        let key = SessionKey::new(-100, Some(7));
        let session = store.ensure_session(key, 100, &defaults).unwrap();
        store
            .conn
            .lock()
            .unwrap()
            .execute(
                "UPDATE sessions SET codex_thread_id='thread' WHERE id=?1",
                [session.id],
            )
            .unwrap();
        let request = TurnRequest {
            session_key: key,
            from_user_id: 200,
            prompt: "member work".into(),
            runtime_instructions: None,
            attachments: vec![],
            review_mode: None,
            override_search_mode: None,
        };
        let turn = store.record_turn_started(session.id, &request).unwrap();
        let payload=serde_json::json!({"message":{"from":{"id":100},"chat":{"id":-100},"message_thread_id":7,"text":"/stop"}}).to_string();
        store
            .conn
            .lock()
            .unwrap()
            .execute(
                "INSERT INTO incoming_updates VALUES(9,?1,'processing','fixture',NULL,'time')",
                [payload],
            )
            .unwrap();
        assert!(store.record_owner_stop(key, 200, 9).is_err());
        assert!(
            store
                .record_owner_stop(SessionKey::new(-100, Some(8)), 100, 9)
                .is_err()
        );
        assert_eq!(store.record_owner_stop(key, 100, 9).unwrap(), turn);
        assert_eq!(store.record_owner_stop(key, 100, 9).unwrap(), turn);
        assert!(store.owner_stop_note(session.id).is_err());
        assert!(store.owner_stop_fresh_input(session.id, Some(8)).is_err());
        assert!(store.owner_stop_fresh_input(session.id, Some(10)).is_ok());
        store
            .record_owner_stop_terminal(turn, "foreign", "provider", "cancelled")
            .unwrap();
        store.record_owner_stop_quiesced(turn).unwrap();
        assert!(store.owner_stop_note(session.id).is_err());
        store
            .record_owner_stop_terminal(turn, "thread", "provider", "cancelled")
            .unwrap();
        assert!(
            store
                .owner_stop_note(session.id)
                .unwrap()
                .unwrap()
                .contains("NEW task")
        );
        store.record_turn_finished(turn, "cancelled", None).unwrap();
        assert!(
            store
                .retry_request_for_turn(turn, key, 100)
                .unwrap()
                .is_none()
        );
    }
}
