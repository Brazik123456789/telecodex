use super::*;
use crate::dialog_control::{self as wire, Kind, Request};
use serde_json::{Value, json};

type BindingRow = (
    i64,
    i64,
    i64,
    i64,
    Option<String>,
    String,
    Option<String>,
    Option<String>,
    i64,
);

// The existing sessions row and shared immutability trigger remain unchanged.
// A settings identity is tied to the exact binding, never just a Telegram address.
fn identity(conn: &Connection, session: i64) -> Result<(String, Value)> {
    let (owner,chat,topic,epoch,thread,cwd,model,effort,group): BindingRow = conn.query_row(
        "SELECT s.creator_user_id,s.chat_id,s.thread_id,s.manual_generation,s.codex_thread_id,s.cwd,s.model,s.reasoning_effort,COALESCE(g.binding_epoch,0) FROM sessions s LEFT JOIN group_bindings g ON g.session_id=s.id WHERE s.id=?1",[session],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?,r.get(7)?,r.get(8)?)))?;
    let link: Option<String> = conn.query_row("SELECT link_id FROM shared_dialog_links WHERE ?1 IN(source_session_id,target_session_id)",[session],|r|r.get(0)).optional()?;
    let seed = match link {
        Some(id) => json!({"sharedLink":id}),
        None => {
            json!({"sessionId":session,"bindingEpoch":epoch,"threadId":thread,"cwd":cwd,"ownerId":owner})
        }
    };
    let mapped: Option<String> = conn.query_row("SELECT settings_id FROM dialog_settings_members WHERE session_id=?1 AND binding_epoch=?2 AND thread_id IS ?3 AND cwd=?4 AND owner_id=?5",params![session,epoch,thread,cwd,owner],|r|r.get(0)).optional()?;
    let id = mapped.unwrap_or_else(|| wire::digest(&seed));
    Ok((
        id,
        json!({"version":1,"ownerId":owner,"sessionId":session,"scope":format!("{chat}:{topic}"),"bindingEpoch":epoch,"groupEpoch":group,"threadId":thread,"cwd":cwd,"model":model,"effort":effort}),
    ))
}
fn settings(conn: &Connection, session: i64) -> Result<Value> {
    let (id, mut value) = identity(conn, session)?;
    let row: Option<(i64, Option<String>, Option<String>)> = conn
        .query_row(
            "SELECT revision,model,effort FROM dialog_settings WHERE settings_id=?1",
            [&id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let revision = if let Some((revision, model, effort)) = row {
        value["model"] = json!(model);
        value["effort"] = json!(effort);
        revision
    } else {
        0
    };
    value["settingsId"] = json!(id);
    value["revision"] = json!(revision);
    // Same effective settings digest in both shared addresses; binding is carried separately.
    value["digest"] = json!(wire::digest(
        &json!({"version":1,"settingsId":id,"revision":revision,"ownerId":value["ownerId"],"threadId":value["threadId"],"cwd":value["cwd"],"model":value["model"],"effort":value["effort"]})
    ));
    Ok(value)
}
fn mutate(
    conn: &Connection,
    current: &Value,
    kind: Kind,
    value: Option<&str>,
    revision: i64,
) -> Result<Value> {
    anyhow::ensure!(current["revision"] == revision, "stale settings revision");
    let mut next = current.clone();
    next[if kind == Kind::SetModel {
        "model"
    } else {
        "effort"
    }] = json!(value);
    save_member(conn, current)?;
    conn.execute("INSERT INTO dialog_settings(settings_id,revision,owner_id,thread_id,cwd,model,effort) VALUES(?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(settings_id) DO UPDATE SET revision=excluded.revision,model=excluded.model,effort=excluded.effort",params![current["settingsId"].as_str(),revision+1,current["ownerId"].as_i64(),current["threadId"].as_str(),current["cwd"].as_str(),next["model"].as_str(),next["effort"].as_str()])?;
    settings(
        conn,
        current["sessionId"].as_i64().context("missing session")?,
    )
}
fn save_member(conn: &Connection, current: &Value) -> Result<()> {
    conn.execute("INSERT INTO dialog_settings_members VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(session_id) DO UPDATE SET binding_epoch=excluded.binding_epoch,thread_id=excluded.thread_id,cwd=excluded.cwd,owner_id=excluded.owner_id,settings_id=excluded.settings_id",params![current["sessionId"].as_i64(),current["bindingEpoch"].as_i64(),current["threadId"].as_str(),current["cwd"].as_str(),current["ownerId"].as_i64(),current["settingsId"].as_str()])?;
    Ok(())
}
impl Store {
    pub(super) fn init_dialog_settings_schema(&self) -> Result<()> {
        self.conn.lock().unwrap().execute_batch("CREATE TABLE IF NOT EXISTS dialog_settings(settings_id TEXT PRIMARY KEY,revision INTEGER NOT NULL,owner_id INTEGER NOT NULL,thread_id TEXT,cwd TEXT NOT NULL,model TEXT,effort TEXT);
        CREATE TABLE IF NOT EXISTS dialog_settings_members(session_id INTEGER PRIMARY KEY,binding_epoch INTEGER NOT NULL,thread_id TEXT,cwd TEXT NOT NULL,owner_id INTEGER NOT NULL,settings_id TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS dialog_control_receipts(request_nonce TEXT PRIMARY KEY,source_receipt TEXT NOT NULL UNIQUE,virtual_update_id INTEGER NOT NULL UNIQUE,actor_id INTEGER NOT NULL,request TEXT NOT NULL,result TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS turn_settings(turn_id INTEGER PRIMARY KEY,snapshot_json TEXT NOT NULL,digest TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS review_settings_rejections(update_id INTEGER PRIMARY KEY,material_receipt TEXT NOT NULL UNIQUE,guard_digest TEXT NOT NULL,observed_digest TEXT NOT NULL,owner_id INTEGER NOT NULL,session_id INTEGER NOT NULL,scope TEXT NOT NULL,reason TEXT NOT NULL,receipt_json TEXT NOT NULL);
        CREATE TRIGGER IF NOT EXISTS review_settings_rejections_immutable_update BEFORE UPDATE ON review_settings_rejections BEGIN SELECT RAISE(ABORT,'immutable no-start rejection'); END;
        CREATE TRIGGER IF NOT EXISTS review_settings_rejections_immutable_delete BEFORE DELETE ON review_settings_rejections BEGIN SELECT RAISE(ABORT,'immutable no-start rejection'); END;
        CREATE TRIGGER IF NOT EXISTS turn_settings_immutable_update BEFORE UPDATE ON turn_settings BEGIN SELECT RAISE(ABORT,'immutable turn settings'); END;
        CREATE TRIGGER IF NOT EXISTS turn_settings_immutable_delete BEFORE DELETE ON turn_settings BEGIN SELECT RAISE(ABORT,'immutable turn settings'); END;")?;
        Ok(())
    }
    pub(super) fn share_settings(
        conn: &Connection,
        source: i64,
        target: i64,
        source_settings: &Value,
    ) -> Result<()> {
        for session in [source, target] {
            let (_, mut binding) = identity(conn, session)?;
            binding["settingsId"] = source_settings["settingsId"].clone();
            save_member(conn, &binding)?;
        }
        Ok(())
    }
    /// Only the qualified exclusive transfer may carry settings across an address/epoch move.
    /// Manual new/rebind paths deliberately retain the ordinary exact-binding reset behavior.
    pub(super) fn transfer_settings(conn: &Connection, session: i64, prior: &Value) -> Result<()> {
        let (_, mut binding) = identity(conn, session)?;
        anyhow::ensure!(
            binding["sessionId"] == prior["sessionId"]
                && binding["ownerId"] == prior["ownerId"]
                && binding["threadId"] == prior["threadId"]
                && !prior["threadId"].is_null()
                && binding["cwd"] == prior["cwd"],
            "transferred settings identity changed"
        );
        binding["settingsId"] = prior["settingsId"].clone();
        save_member(conn, &binding)
    }
    pub(super) fn settings_for_session(conn: &Connection, session: i64) -> Result<Value> {
        settings(conn, session)
    }
    pub(super) fn adopt_initial_settings(conn: &Connection, prior: &Value) -> Result<()> {
        if prior["threadId"].is_null() {
            let (_, mut binding) = identity(conn, prior["sessionId"].as_i64().unwrap())?;
            binding["settingsId"] = prior["settingsId"].clone();
            save_member(conn, &binding)?;
            conn.execute(
                "UPDATE dialog_settings SET thread_id=?2 WHERE settings_id=?1",
                params![prior["settingsId"].as_str(), binding["threadId"].as_str()],
            )?;
        }
        Ok(())
    }
    pub fn configure_dialog_settings(&self, enabled: bool) -> Result<()> {
        // Turning a qualified profile off cannot silently fall back to stale raw settings.
        if !enabled {
            let present: bool = self.conn.lock().unwrap().query_row(
                "SELECT EXISTS(SELECT 1 FROM dialog_settings)",
                [],
                |r| r.get(0),
            )?;
            anyhow::ensure!(!present, "saved dialog settings require dialog_control_v1");
        }
        self.dialog_settings_enabled
            .store(enabled, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
    pub(super) fn apply_effective_settings(
        conn: &Connection,
        session: &mut SessionRecord,
    ) -> Result<()> {
        let current = settings(conn, session.id)?;
        session.model = current["model"].as_str().map(str::to_string);
        session.reasoning_effort = current["effort"].as_str().map(str::to_string);
        Ok(())
    }
    pub fn dialog_settings(&self, key: SessionKey) -> Result<Value> {
        let conn = self.conn.lock().unwrap();
        let session: i64 = conn.query_row(
            "SELECT id FROM sessions WHERE chat_id=?1 AND thread_id=?2",
            params![key.chat_id, key.thread_id],
            |r| r.get(0),
        )?;
        settings(&conn, session)
    }
    pub fn dialog_control(&self, request: &Request, update: i64, commit: bool) -> Result<Value> {
        self.dialog_control_with_metadata(request, update, commit, None)
    }
    pub fn dialog_control_result(&self, nonce: &str) -> Result<Option<Value>> {
        self.conn
            .lock()
            .unwrap()
            .query_row(
                "SELECT result FROM dialog_control_receipts WHERE request_nonce=?1",
                [nonce],
                |r| r.get::<_, String>(0),
            )
            .optional()?
            .map(|s| serde_json::from_str(&s).map_err(Into::into))
            .transpose()
    }
    pub fn dialog_control_with_metadata(
        &self,
        request: &Request,
        update: i64,
        commit: bool,
        metadata: Option<Value>,
    ) -> Result<Value> {
        anyhow::ensure!(
            self.dialog_settings_enabled
                .load(std::sync::atomic::Ordering::SeqCst),
            "dialog settings disabled"
        );
        let key = request.validate(Utc::now().timestamp_millis())?;
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let current = settings(&tx, request.session_id)?;
        anyhow::ensure!(
            current["scope"] == request.scope
                && current["ownerId"] == request.owner_id
                && current["bindingEpoch"] == request.binding_epoch
                && current["groupEpoch"] == request.group_epoch
                && current["threadId"] == json!(request.thread_id)
                && current["cwd"] == request.cwd,
            "dialog binding changed"
        );
        if key.chat_id < 0 {
            let valid: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM group_bindings WHERE session_id=?1 AND owner_id=?2 AND binding_epoch=?3)",params![request.session_id,request.owner_id,request.group_epoch],|r|r.get(0))?;
            anyhow::ensure!(valid, "bound group required");
        }
        let encoded = serde_json::to_string(request)?;
        let prior: Option<(String, String)> = tx
            .query_row(
                "SELECT request,result FROM dialog_control_receipts WHERE request_nonce=?1",
                [&request.request_nonce],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        if let Some((old, result)) = prior {
            anyhow::ensure!(old == encoded, "control nonce reused");
            return Ok(serde_json::from_str(&result)?);
        }
        // Validate CAS even before a catalog read. Recheck in the transaction after RPC.
        if request.kind.mutation() {
            anyhow::ensure!(
                current["revision"] == request.params.expected_revision.unwrap(),
                "stale settings revision"
            );
        }
        if !commit {
            return Ok(current);
        }
        let mut result = if request.kind.mutation() {
            mutate(
                &tx,
                &current,
                request.kind,
                request.params.value.as_ref().and_then(Value::as_str),
                request.params.expected_revision.unwrap(),
            )?
        } else {
            current
        };
        if let Some(Value::Object(fields)) = metadata {
            result.as_object_mut().unwrap().extend(fields);
        }
        tx.execute(
            "INSERT INTO dialog_control_receipts VALUES(?1,?2,?3,?4,?5,?6)",
            params![
                request.request_nonce,
                request.source.source_receipt,
                update,
                request.actor_id,
                encoded,
                serde_json::to_string(&result)?
            ],
        )?;
        tx.commit()?;
        Ok(result)
    }
    pub(super) fn set_effective_setting(
        &self,
        key: SessionKey,
        kind: Kind,
        value: Option<&str>,
    ) -> Result<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let session: i64 = tx.query_row(
            "SELECT id FROM sessions WHERE chat_id=?1 AND thread_id=?2",
            params![key.chat_id, key.thread_id],
            |r| r.get(0),
        )?;
        let current = settings(&tx, session)?;
        mutate(
            &tx,
            &current,
            kind,
            value,
            current["revision"].as_i64().unwrap(),
        )?;
        tx.commit()?;
        Ok(())
    }
    /// A single transaction freezes the settings with creation of the local turn.
    pub fn start_turn_with_settings(
        &self,
        session: &mut SessionRecord,
        request: &TurnRequest,
        parent: Option<i64>,
    ) -> Result<i64> {
        self.start_guarded_turn_with_settings(session, request, parent, None)
    }

    pub fn start_guarded_turn_with_settings(
        &self,
        session: &mut SessionRecord,
        request: &TurnRequest,
        parent: Option<i64>,
        guard: Option<(&crate::telegram::ReviewSettingsGuard, i64)>,
    ) -> Result<i64> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let current = settings(&tx, session.id)?;
        anyhow::ensure!(
            current["scope"] == format!("{}:{}", session.key.chat_id, session.key.thread_id)
                && current["threadId"] == json!(session.codex_thread_id)
                && current["cwd"] == json!(session.cwd)
                && request.session_key == session.key,
            "turn binding changed before snapshot"
        );
        if let Some((guard, update)) = guard {
            anyhow::ensure!(
                parent.is_none() && request.from_user_id == guard.owner_id,
                "review cannot inherit or steer another turn"
            );
            self.validate_review_guard_binding(&tx, guard, update, &current)?;
            if current["digest"] != guard.expected_effective_digest {
                self.reject_review_before_start(&tx, guard, update, &current)?;
                tx.commit()?;
                return Err(super::review_settings::RejectedBeforeStart.into());
            }
        }
        let snapshot = match parent {
            Some(turn) => {
                let raw: String = tx.query_row("SELECT snapshot_json FROM turn_settings WHERE turn_id=?1 AND json_extract(snapshot_json,'$.sessionId')=?2",params![turn,session.id],|r|r.get(0))?;
                serde_json::from_str(&raw)?
            }
            None => current,
        };
        tx.execute("UPDATE sessions SET busy=1 WHERE id=?1", [session.id])?;
        tx.execute("INSERT INTO turns(session_id,from_user_id,prompt,review_json,status,started_at,instance_id) VALUES(?1,?2,?3,?4,'running',?5,?6)",params![session.id,request.from_user_id,request.prompt,serde_json::to_string(&request.review_mode)?,now_string(),self.instance_id])?;
        let turn = tx.last_insert_rowid();
        tx.execute(
            "INSERT INTO turn_settings VALUES(?1,?2,?3)",
            params![
                turn,
                serde_json::to_string(&snapshot)?,
                wire::digest(&snapshot)
            ],
        )?;
        if let Some((_, update)) = guard {
            let changed = tx.execute("UPDATE incoming_updates SET status='started',turn_id=?3,updated_at=?4 WHERE update_id=?1 AND instance_id=?2 AND status='queued' AND turn_id IS NULL", params![update,self.instance_id,turn,now_string()])?;
            anyhow::ensure!(changed == 1, "sealed review cannot start twice");
        }
        tx.commit()?;
        session.model = snapshot["model"].as_str().map(str::to_string);
        session.reasoning_effort = snapshot["effort"].as_str().map(str::to_string);
        Ok(turn)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn defaults() -> SessionDefaults {
        SessionDefaults {
            cwd: std::env::temp_dir(),
            model: None,
            reasoning_effort: Some("medium".into()),
            session_prompt: None,
            sandbox_mode: "read-only".into(),
            approval_policy: "never".into(),
            search_mode: SearchMode::Disabled,
            add_dirs: vec![],
        }
    }
    fn control(store: &Store, key: SessionKey, actor: i64, kind: Kind, value: Value) -> Request {
        let s = store.dialog_settings(key).unwrap();
        let now = Utc::now().timestamp_millis();
        serde_json::from_value(json!({"version":1,"requestNonce":Uuid::now_v7(),"ownerId":100,"actorId":actor,"scope":s["scope"],"sessionId":s["sessionId"],"bindingEpoch":s["bindingEpoch"],"groupEpoch":s["groupEpoch"],"threadId":s["threadId"],"cwd":s["cwd"],"source":{"realUpdateId":1,"sourceReceipt":Uuid::now_v7(),"membershipRevision":1,"receivedAt":now,"expiresAt":now+60000},"kind":kind,"params":if kind.mutation(){json!({"expectedRevision":s["revision"],"value":value})}else{json!({})}})).unwrap()
    }
    fn request(key: SessionKey) -> TurnRequest {
        TurnRequest {
            session_key: key,
            from_user_id: 100,
            prompt: "fixture".into(),
            runtime_instructions: None,
            attachments: vec![],
            review_mode: None,
            override_search_mode: None,
        }
    }
    #[test]
    fn overlay_cas_snapshot_rollback_and_initial_binding_survive_restart_without_legacy_rewrite() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let store = Store::open(tmp.path(), &[100], &defaults()).unwrap();
        let key = SessionKey::new(100, None);
        let other = SessionKey::new(100, Some(7));
        let mut session = store.ensure_session(key, 100, &defaults()).unwrap();
        store.ensure_session(other, 100, &defaults()).unwrap();
        store.set_session_model(key, Some("legacy-model")).unwrap();
        let c = control(&store, key, 100, Kind::SetModel, json!("synthetic-model"));
        assert!(store.dialog_control(&c, 1, true).is_err());
        store.configure_dialog_settings(true).unwrap();
        store.conn.lock().unwrap().execute_batch("CREATE TRIGGER reject_control BEFORE INSERT ON dialog_control_receipts BEGIN SELECT RAISE(ABORT,'rollback fixture'); END;").unwrap();
        assert!(store.dialog_control(&c, 1, true).is_err());
        assert_eq!(store.dialog_settings(key).unwrap()["revision"], 0);
        store
            .conn
            .lock()
            .unwrap()
            .execute_batch("DROP TRIGGER reject_control")
            .unwrap();
        let accepted = store.dialog_control(&c, 1, true).unwrap();
        assert_eq!(accepted["revision"], 1);
        assert_eq!(store.dialog_control(&c, 1, true).unwrap(), accepted);
        assert!(store.dialog_settings(other).unwrap()["model"].is_null());
        let mut reused = c.clone();
        reused.request_nonce = Uuid::now_v7().to_string();
        assert!(store.dialog_control(&reused, 2, true).is_err());
        let turn = store
            .start_turn_with_settings(&mut session, &request(key), None)
            .unwrap();
        assert_eq!(session.model.as_deref(), Some("synthetic-model"));
        store.set_session_codex_thread(key, "first-native").unwrap();
        let bound = store.dialog_settings(key).unwrap();
        assert_eq!(bound["settingsId"], accepted["settingsId"]);
        assert_eq!(bound["revision"], 1);
        assert_eq!(bound["model"], "synthetic-model");
        assert_eq!(bound["threadId"], "first-native");
        assert!(store.dialog_control(&c, 1, true).is_err()); // old tuple cannot replay after bind
        let next = control(&store, key, 100, Kind::SetModel, Value::Null);
        store.dialog_control(&next, 2, true).unwrap();
        let mut stale = next.clone();
        stale.request_nonce = Uuid::now_v7().to_string();
        stale.source.source_receipt = Uuid::now_v7().to_string();
        assert!(store.dialog_control(&stale, 3, true).is_err());
        assert!(store.get_session(key).unwrap().unwrap().model.is_none());
        let effort_default = control(&store, key, 100, Kind::SetEffort, Value::Null);
        store.dialog_control(&effort_default, 3, true).unwrap();
        assert!(
            store
                .get_session(key)
                .unwrap()
                .unwrap()
                .reasoning_effort
                .is_none()
        );
        assert_eq!(session.reasoning_effort.as_deref(), Some("medium"));
        assert_eq!(session.model.as_deref(), Some("synthetic-model"));
        let mut successor = store.get_session(key).unwrap().unwrap();
        let successor_turn = store
            .start_turn_with_settings(&mut successor, &request(key), None)
            .unwrap();
        assert!(successor.model.is_none());
        assert!(successor.reasoning_effort.is_none());
        let mut late = store.get_session(key).unwrap().unwrap();
        let late_turn = store
            .start_turn_with_settings(&mut late, &request(key), Some(turn))
            .unwrap();
        assert_eq!(late.model.as_deref(), Some("synthetic-model"));
        let conn = store.conn.lock().unwrap();
        let raw: Option<String> = conn
            .query_row(
                "SELECT model FROM sessions WHERE id=?1",
                [session.id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(raw.as_deref(), Some("legacy-model"));
        assert_eq!(
            conn.query_row(
                "SELECT reasoning_effort FROM sessions WHERE id=?1",
                [session.id],
                |r| r.get::<_, Option<String>>(0)
            )
            .unwrap()
            .as_deref(),
            Some("medium")
        );
        assert!(
            conn.execute(
                "UPDATE turn_settings SET digest='changed' WHERE turn_id=?1",
                [turn]
            )
            .is_err()
        );
        let saved: String = conn
            .query_row(
                "SELECT snapshot_json FROM turn_settings WHERE turn_id=?1",
                [turn],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            conn.query_row(
                "SELECT snapshot_json FROM turn_settings WHERE turn_id=?1",
                [late_turn],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
            saved
        );
        assert_ne!(
            conn.query_row(
                "SELECT snapshot_json FROM turn_settings WHERE turn_id=?1",
                [successor_turn],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
            saved
        );
        drop(conn);
        store.release_instance_lock().unwrap();
        drop(store);
        let store = Store::open(tmp.path(), &[100], &defaults()).unwrap();
        assert!(store.configure_dialog_settings(false).is_err());
        store.configure_dialog_settings(true).unwrap();
        assert_eq!(store.dialog_settings(key).unwrap()["revision"], 3);
        let reread: String = store
            .conn
            .lock()
            .unwrap()
            .query_row(
                "SELECT snapshot_json FROM turn_settings WHERE turn_id=?1",
                [turn],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(reread, saved);
    }
    #[test]
    fn exclusive_transfer_preserves_settings_transactionally_and_rejects_late_source_controls() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let store = Store::open(tmp.path(), &[100], &defaults()).unwrap();
        let source = SessionKey::new(100, None);
        let target = SessionKey::new(-100, Some(7));
        store.ensure_session(source, 100, &defaults()).unwrap();
        store
            .set_session_model(source, Some("legacy-model"))
            .unwrap();
        store
            .attach_session_codex_thread(source, "native-transfer")
            .unwrap();
        store.configure_dialog_settings(true).unwrap();
        store
            .set_session_model(source, Some("synthetic-model"))
            .unwrap();
        store
            .set_session_reasoning_effort(source, Some("low"))
            .unwrap();
        let mut original = store.get_session(source).unwrap().unwrap();
        let turn = store
            .start_turn_with_settings(&mut original, &request(source), None)
            .unwrap();
        store.record_turn_finished(turn, "completed", None).unwrap();
        store.set_session_busy(source, false).unwrap();
        store
            .set_explicit_session_title(source, "Source title")
            .unwrap();
        store
            .save_bot_state("session_title_created:100:0", "2026-12-18T00:00:00Z")
            .unwrap();
        let destination = store.group_bind(target, 100, &defaults()).unwrap();
        store
            .set_session_model(target, Some("stale-destination-model"))
            .unwrap();
        store
            .set_explicit_session_title(target, "Stale destination title")
            .unwrap();
        let before = store.dialog_settings(source).unwrap();
        let destination_before = store.dialog_settings(target).unwrap();
        let late_source = control(&store, source, 100, Kind::SetEffort, json!("high"));
        let late_target = control(&store, target, 200, Kind::SetEffort, json!("high"));
        let transfer: crate::group::Control = serde_json::from_value(json!({"version":1,"requestNonce":Uuid::now_v7(),"ownerId":100,"kind":"transfer","params":{"transferId":Uuid::now_v7(),"sourceScope":"100:0","targetScope":"-100:7","expectedSessionId":original.id,"expectedBindingEpoch":before["bindingEpoch"]}})).unwrap();
        let saved: String = store
            .conn
            .lock()
            .unwrap()
            .query_row(
                "SELECT snapshot_json FROM turn_settings WHERE turn_id=?1",
                [turn],
                |r| r.get(0),
            )
            .unwrap();
        store.conn.lock().unwrap().execute_batch("CREATE TRIGGER reject_transfer BEFORE INSERT ON group_transfers BEGIN SELECT RAISE(ABORT,'rollback fixture'); END;").unwrap();
        assert!(store.group_transfer(&transfer, 0).is_err());
        assert_eq!(store.dialog_settings(source).unwrap(), before);
        assert_eq!(store.dialog_settings(target).unwrap(), destination_before);
        assert_eq!(
            store.explicit_session_title(target).unwrap().as_deref(),
            Some("Stale destination title")
        );
        store
            .conn
            .lock()
            .unwrap()
            .execute_batch("DROP TRIGGER reject_transfer")
            .unwrap();
        let receipt = store.group_transfer(&transfer, 0).unwrap();
        let moved = store.dialog_settings(target).unwrap();
        for field in [
            "settingsId",
            "revision",
            "model",
            "effort",
            "digest",
            "threadId",
            "cwd",
            "ownerId",
            "sessionId",
        ] {
            assert_eq!(moved[field], before[field], "{field}");
        }
        assert_eq!(
            moved["bindingEpoch"],
            before["bindingEpoch"].as_i64().unwrap() + 1
        );
        assert_eq!(moved["scope"], "-100:7");
        assert!(store.get_session(source).unwrap().is_none());
        assert!(store.group_scope_closed(source).unwrap());
        assert_eq!(
            store.explicit_session_title(target).unwrap().as_deref(),
            Some("Source title")
        );
        assert_eq!(
            store.session_title_created_at(target).unwrap(),
            "2026-12-18T00:00:00Z"
        );
        let conn = store.conn.lock().unwrap();
        assert_eq!(
            conn.query_row(
                "SELECT count(*) FROM dialog_settings_members WHERE session_id=?1",
                [destination["sessionId"].as_i64().unwrap()],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            0
        );
        assert_eq!(
            conn.query_row(
                "SELECT count(*) FROM dialog_settings WHERE settings_id=?1",
                [destination_before["settingsId"].as_str().unwrap()],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            1
        );
        assert_eq!(
            conn.query_row(
                "SELECT snapshot_json FROM turn_settings WHERE turn_id=?1",
                [turn],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
            saved
        );
        assert_eq!(
            conn.query_row(
                "SELECT model FROM sessions WHERE id=?1",
                [original.id],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
            "legacy-model"
        );
        drop(conn);
        assert!(store.dialog_control(&late_source, 10, true).is_err());
        assert!(store.dialog_control(&late_target, 11, true).is_err());
        let mut next = store.get_session(target).unwrap().unwrap();
        let next_turn = store
            .start_turn_with_settings(&mut next, &request(target), None)
            .unwrap();
        assert_eq!(next.model.as_deref(), Some("synthetic-model"));
        assert_eq!(next.reasoning_effort.as_deref(), Some("low"));
        store
            .record_turn_finished(next_turn, "completed", None)
            .unwrap();
        store.set_session_busy(target, false).unwrap();
        let next_change = control(&store, target, 200, Kind::SetEffort, json!("high"));
        store.dialog_control(&next_change, 12, true).unwrap();
        assert_eq!(store.group_transfer(&transfer, 0).unwrap(), receipt);
        let changed = store.dialog_settings(target).unwrap();
        assert_eq!(changed["settingsId"], before["settingsId"]);
        assert_eq!(changed["revision"], 3);
        assert_eq!(changed["effort"], "high");
        store.release_instance_lock().unwrap();
        drop(store);
        let store = Store::open(tmp.path(), &[100], &defaults()).unwrap();
        store.configure_dialog_settings(true).unwrap();
        assert_eq!(store.dialog_settings(target).unwrap(), changed);
        assert_eq!(store.group_transfer(&transfer, 0).unwrap(), receipt);
        // Explicit new/rebind still resets membership rather than carrying a stale overlay.
        store.group_new_session(target, 100).unwrap();
        let fresh = store.dialog_settings(target).unwrap();
        assert_ne!(fresh["settingsId"], before["settingsId"]);
        assert_eq!(fresh["revision"], 0);
        store
            .attach_session_codex_thread(target, "manual-new-binding")
            .unwrap();
        assert_eq!(store.dialog_settings(target).unwrap()["revision"], 0);
    }

    #[test]
    fn shared_member_and_owner_same_overlay_preserve_immutable_identity_unknown_and_raw_guards() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let store = Store::open(tmp.path(), &[100], &defaults()).unwrap();
        store.configure_dialog_settings(true).unwrap();
        let source = SessionKey::new(100, None);
        let target = SessionKey::new(-100, Some(7));
        store.ensure_session(source, 100, &defaults()).unwrap();
        store
            .set_session_codex_thread(source, "native-same")
            .unwrap();
        store
            .set_session_model(source, Some("owner-model"))
            .unwrap();
        let before = store.dialog_settings(source).unwrap();
        let from = store.group_session(source, 100).unwrap();
        let to = store.group_bind(target, 100, &defaults()).unwrap();
        let link:crate::group::Control=serde_json::from_value(json!({"version":1,"requestNonce":Uuid::now_v7(),"ownerId":100,"kind":"linkShared","params":{"linkId":Uuid::now_v7(),"sourceScope":"100:0","targetScope":"-100:7","expectedSessionId":from["sessionId"],"expectedBindingEpoch":from["bindingEpoch"],"expectedTargetSessionId":to["sessionId"],"expectedTargetBindingEpoch":to["bindingEpoch"],"expectedGroupEpoch":to["groupEpoch"],"expectedThreadId":"native-same","expectedCwd":defaults().cwd}})).unwrap();
        store.link_shared(&link, 0).unwrap();
        assert_eq!(
            store.dialog_settings(target).unwrap()["settingsId"],
            before["settingsId"]
        );
        assert_eq!(
            store.dialog_settings(target).unwrap()["model"],
            "owner-model"
        );
        store
            .conn
            .lock()
            .unwrap()
            .execute("UPDATE shared_dialog_links SET lane_state='unknown'", [])
            .unwrap();
        let member = control(&store, target, 200, Kind::SetEffort, json!("high"));
        let result = store.dialog_control(&member, 1, true).unwrap();
        assert_eq!(result["revision"], 2);
        assert!(store.get_user(200).unwrap().is_none());
        assert_eq!(
            store
                .get_session(source)
                .unwrap()
                .unwrap()
                .reasoning_effort
                .as_deref(),
            Some("high")
        );
        assert_eq!(
            store.dialog_settings(source).unwrap()["digest"],
            result["digest"]
        );
        store.set_session_model(source, None).unwrap();
        assert!(store.get_session(target).unwrap().unwrap().model.is_none());
        let conn = store.conn.lock().unwrap();
        assert_eq!(
            conn.query_row("SELECT lane_state FROM shared_dialog_links", [], |r| r
                .get::<_, String>(
                0
            ))
            .unwrap(),
            "unknown"
        );
        assert!(
            conn.execute(
                "UPDATE sessions SET model='bypass' WHERE id=?1",
                [from["sessionId"].as_i64().unwrap()]
            )
            .is_err()
        );
        assert!(
            conn.query_row(
                "SELECT model FROM sessions WHERE id=?1",
                [from["sessionId"].as_i64().unwrap()],
                |r| r.get::<_, Option<String>>(0)
            )
            .unwrap()
            .is_none()
        );
        drop(conn);
        for field in [
            "actorId",
            "ownerId",
            "scope",
            "sessionId",
            "bindingEpoch",
            "groupEpoch",
            "threadId",
            "cwd",
        ] {
            let read = control(&store, target, 200, Kind::ReadSettings, Value::Null);
            let mut value = serde_json::to_value(read).unwrap();
            value[field] = match field {
                "scope" => json!("-101:7"),
                "threadId" => json!("foreign"),
                "cwd" => json!("/foreign"),
                "actorId" => json!(0),
                _ => json!(999),
            };
            assert!(
                store
                    .dialog_control(&serde_json::from_value(value).unwrap(), 90, true)
                    .is_err(),
                "{field}"
            );
        }
    }
}
