use super::*;
use crate::group::{Input, scope};
use serde_json::{Value, json};

impl Store {
    pub(super) fn init_group_schema(&self) -> Result<()> {
        self.conn.lock().unwrap().execute_batch("CREATE TABLE IF NOT EXISTS group_bindings(chat_id INTEGER NOT NULL,thread_id INTEGER NOT NULL,session_id INTEGER NOT NULL UNIQUE,owner_id INTEGER NOT NULL,binding_epoch INTEGER NOT NULL,PRIMARY KEY(chat_id,thread_id));
        CREATE TABLE IF NOT EXISTS group_closed_scopes(chat_id INTEGER NOT NULL,thread_id INTEGER NOT NULL,owner_id INTEGER NOT NULL,transfer_id TEXT NOT NULL,PRIMARY KEY(chat_id,thread_id));
        CREATE TABLE IF NOT EXISTS group_transfers(id TEXT PRIMARY KEY,request TEXT NOT NULL,receipt TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS group_input_authority(update_id INTEGER PRIMARY KEY,grant_id TEXT NOT NULL UNIQUE,session_id INTEGER NOT NULL,owner_id INTEGER NOT NULL,author_id INTEGER NOT NULL,binding_epoch INTEGER NOT NULL,policy_version INTEGER NOT NULL,material_receipt TEXT NOT NULL UNIQUE);
        CREATE TABLE IF NOT EXISTS group_turn_authority(turn_id INTEGER PRIMARY KEY,session_id INTEGER NOT NULL,owner_id INTEGER NOT NULL,author_id INTEGER NOT NULL,binding_epoch INTEGER NOT NULL,grant_id TEXT NOT NULL);")?;
        self.conn
            .lock()
            .unwrap()
            .execute_batch(include_str!("schema/group_new_generations.sql"))?;
        Ok(())
    }
    pub fn group_scope_closed(&self, key: SessionKey) -> Result<bool> {
        Ok(self.conn.lock().unwrap().query_row(
            "SELECT EXISTS(SELECT 1 FROM group_closed_scopes WHERE chat_id=?1 AND thread_id=?2)",
            params![key.chat_id, key.thread_id],
            |r| r.get(0),
        )?)
    }
    pub fn group_bind(
        &self,
        key: SessionKey,
        owner: i64,
        defaults: &SessionDefaults,
    ) -> Result<Value> {
        anyhow::ensure!(
            key.chat_id < 0 && !self.group_scope_closed(key)?,
            "group scope unavailable"
        );
        let session = self.ensure_session(key, owner, defaults)?;
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let actual: i64 = tx.query_row(
            "SELECT creator_user_id FROM sessions WHERE id=?1",
            [session.id],
            |r| r.get(0),
        )?;
        anyhow::ensure!(actual == owner, "group owner differs");
        let existing: Option<i64> = tx
            .query_row(
                "SELECT owner_id FROM group_bindings WHERE chat_id=?1 AND thread_id=?2",
                params![key.chat_id, key.thread_id],
                |r| r.get(0),
            )
            .optional()?;
        if existing.is_none() {
            anyhow::ensure!(
                !session.busy && session.codex_thread_id.is_none(),
                "group destination occupied"
            );
            tx.execute(
                "INSERT INTO group_bindings VALUES(?1,?2,?3,?4,1)",
                params![key.chat_id, key.thread_id, session.id, owner],
            )?;
            tx.execute(
                "UPDATE sessions SET force_fresh_thread=1 WHERE id=?1",
                [session.id],
            )?;
        } else {
            anyhow::ensure!(existing == Some(owner), "group binding owner differs");
        }
        tx.commit()?;
        drop(conn);
        self.group_session(key, owner)
    }
    #[cfg(test)]
    pub fn group_new_session(&self, key: SessionKey, owner: i64) -> Result<Value> {
        self.group_new_session_from_update(key, owner, None)
    }
    pub fn group_new_session_from_update(
        &self,
        key: SessionKey,
        owner: i64,
        origin: Option<(i64, &str)>,
    ) -> Result<Value> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let session:i64=tx.query_row("SELECT s.id FROM sessions s JOIN group_bindings g ON g.session_id=s.id WHERE s.chat_id=?1 AND s.thread_id=?2 AND s.creator_user_id=?3 AND g.owner_id=?3 AND s.busy=0",params![key.chat_id,key.thread_id,owner],|r|r.get(0))?;
        let held:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM incoming_updates WHERE status IN ('received','processing','queued','steering','answering','started','undetermined') AND json_extract(payload_json,'$.message.chat.id')=?1 AND COALESCE(json_extract(payload_json,'$.message.message_thread_id'),0)=?2) OR EXISTS(SELECT 1 FROM turns WHERE session_id=?3 AND status='running')",params![key.chat_id,key.thread_id,session],|r|r.get(0))?;
        anyhow::ensure!(!held, "group new session requires idle known scope");
        tx.execute("UPDATE sessions SET codex_thread_id=NULL,force_fresh_thread=1,last_assistant_text=NULL,manual_generation=manual_generation+1,question_epoch=question_epoch+1 WHERE id=?1",[session])?;
        tx.execute("UPDATE sessions SET session_title=NULL WHERE id=?1 AND NOT EXISTS(SELECT 1 FROM bot_state WHERE key=?2)",params![session,format!("session_title_owner:{}:{}",key.chat_id,key.thread_id)])?;
        tx.execute("INSERT INTO bot_state(key,value) VALUES(?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value",params![format!("session_title_created:{}:{}",key.chat_id,key.thread_id),now_string()])?;
        tx.execute(
            "UPDATE group_bindings SET binding_epoch=binding_epoch+1 WHERE session_id=?1",
            [session],
        )?;
        tx.execute(
            "UPDATE question_sets_v2 SET revoked=1 WHERE session_id=?1",
            [session],
        )?;
        if let Some((update, nonce)) = origin {
            self.record_group_new_generation(&tx, key, session, owner, update, nonce)?;
        }
        tx.commit()?;
        drop(conn);
        self.group_session(key, owner)
    }

    pub fn group_session(&self, key: SessionKey, owner: i64) -> Result<Value> {
        let conn = self.conn.lock().unwrap();
        Ok(conn.query_row("SELECT s.id,s.codex_thread_id,s.cwd,s.manual_generation,s.busy,COALESCE(g.binding_epoch,0) FROM sessions s LEFT JOIN group_bindings g ON g.session_id=s.id WHERE s.chat_id=?1 AND s.thread_id=?2 AND s.creator_user_id=?3",params![key.chat_id,key.thread_id,owner],|r|Ok(json!({"sessionId":r.get::<_,i64>(0)?,"threadId":r.get::<_,Option<String>>(1)?,"cwd":r.get::<_,String>(2)?,"bindingEpoch":r.get::<_,i64>(3)?,"busy":r.get::<_,bool>(4)?,"groupEpoch":r.get::<_,i64>(5)?,"scope":format!("{}:{}",key.chat_id,key.thread_id)})))?)
    }
    pub fn admit_group_authority(&self, update: i64, input: &Input) -> Result<()> {
        let key = input.validate()?;
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let session:i64=tx.query_row("SELECT g.session_id FROM group_bindings g JOIN sessions s ON s.id=g.session_id WHERE g.chat_id=?1 AND g.thread_id=?2 AND g.owner_id=?3 AND s.creator_user_id=?3 AND g.binding_epoch=?4",params![key.chat_id,key.thread_id,input.owner_id,input.binding_epoch],|r|r.get(0))?;
        tx.execute(
            "INSERT INTO group_input_authority VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
            params![
                update,
                input.grant_id,
                session,
                input.owner_id,
                input.author_id,
                input.binding_epoch,
                input.policy_version,
                input.material_receipt
            ],
        )?;
        tx.commit()?;
        Ok(())
    }
    pub fn input_authority_owner(
        &self,
        update: Option<i64>,
        key: SessionKey,
        author: i64,
    ) -> Result<i64> {
        let Some(update) = update else {
            return Ok(author);
        };
        let conn = self.conn.lock().unwrap();
        let record: Option<(i64, i64)> = conn
            .query_row(
                "SELECT owner_id,author_id FROM group_input_authority WHERE update_id=?1",
                [update],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((owner, actual)) = record else {
            return Ok(author);
        };
        anyhow::ensure!(actual == author, "group author changed");
        let valid:bool=conn.query_row("SELECT EXISTS(SELECT 1 FROM group_input_authority a JOIN group_bindings g ON g.session_id=a.session_id AND g.binding_epoch=a.binding_epoch JOIN sessions s ON s.id=a.session_id WHERE a.update_id=?1 AND g.owner_id=a.owner_id AND s.creator_user_id=a.owner_id AND g.chat_id=?2 AND g.thread_id=?3 AND s.chat_id=?2 AND s.thread_id=?3)",params![update,key.chat_id,key.thread_id],|r|r.get(0))?;
        anyhow::ensure!(valid, "group input binding changed");
        Ok(owner)
    }
    pub fn link_group_turn_authority(&self, update: i64, turn: i64) -> Result<()> {
        self.conn.lock().unwrap().execute("INSERT INTO group_turn_authority SELECT ?2,session_id,owner_id,author_id,binding_epoch,grant_id FROM group_input_authority WHERE update_id=?1",params![update,turn])?;
        Ok(())
    }
    pub fn group_transfer_status(&self, id: &str) -> Result<Value> {
        let conn = self.conn.lock().unwrap();
        let receipt: Option<String> = conn
            .query_row(
                "SELECT receipt FROM group_transfers WHERE id=?1",
                [id],
                |r| r.get(0),
            )
            .optional()?;
        Ok(receipt
            .map(|r| serde_json::from_str(&r))
            .transpose()?
            .unwrap_or(json!({"transferId":id,"status":"absent"})))
    }
    pub fn group_transfer(&self, request: &crate::group::Control, update_id: i64) -> Result<Value> {
        let p = &request.params;
        let id = p.transfer_id.as_deref().context("missing transfer ID")?;
        let source = scope(p.source_scope.as_deref().context("missing source")?)?;
        let target = scope(p.target_scope.as_deref().context("missing target")?)?;
        anyhow::ensure!(
            target.chat_id < 0 && source != target,
            "invalid transfer scopes"
        );
        // Request identity excludes the delivery nonce; status/retry is read-only/idempotent.
        let identity = serde_json::to_string(&json!({"owner":request.owner_id,"params":p}))?;
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let old: Option<(String, String)> = tx
            .query_row(
                "SELECT request,receipt FROM group_transfers WHERE id=?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        if let Some((known, receipt)) = old {
            anyhow::ensure!(known == identity, "transfer identity changed");
            return Ok(serde_json::from_str(&receipt)?);
        }
        let (session,owner,epoch,thread,cwd):(i64,i64,i64,Option<String>,String)=tx.query_row("SELECT id,creator_user_id,manual_generation,codex_thread_id,cwd FROM sessions WHERE chat_id=?1 AND thread_id=?2 AND busy=0",params![source.chat_id,source.thread_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)))?;
        anyhow::ensure!(
            owner == request.owner_id
                && Some(session) == p.expected_session_id
                && Some(epoch) == p.expected_binding_epoch
                && thread.is_some(),
            "source transfer binding changed"
        );
        for key in [source, target] {
            let held:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM incoming_updates WHERE update_id!=?3 AND status IN ('received','processing','queued','steering','answering','started','undetermined') AND COALESCE(json_extract(payload_json,'$.message.chat.id'),json_extract(payload_json,'$.callback_query.message.chat.id'))=?1 AND COALESCE(json_extract(payload_json,'$.message.message_thread_id'),json_extract(payload_json,'$.callback_query.message.message_thread_id'),0)=?2)",params![key.chat_id,key.thread_id,update_id],|r|r.get(0))?;
            anyhow::ensure!(!held, "scope has pending or unknown input");
            let busy:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM turns t JOIN sessions s ON s.id=t.session_id WHERE s.chat_id=?1 AND s.thread_id=?2 AND t.status='running')",params![key.chat_id,key.thread_id],|r|r.get(0))?;
            anyhow::ensure!(!busy, "scope has active turn");
        }
        let source_settings = Self::settings_for_session(&tx, session)?;
        let destination:Option<(i64,i64,bool,Option<String>,String)>=tx.query_row("SELECT id,creator_user_id,busy,codex_thread_id,cwd FROM sessions WHERE chat_id=?1 AND thread_id=?2",params![target.chat_id,target.thread_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).optional()?;
        if let Some((dest, destowner, busy, current, destcwd)) = destination {
            anyhow::ensure!(
                destowner == owner && !busy && current.is_none() && destcwd == cwd,
                "destination occupied or different project"
            );
            let history: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM turns WHERE session_id=?1)",
                [dest],
                |r| r.get(0),
            )?;
            anyhow::ensure!(!history, "destination has history");
            tx.execute("DELETE FROM group_bindings WHERE session_id=?1", [dest])?;
            // Remove only the replaced slot's membership; settings/receipts remain audit history.
            tx.execute(
                "DELETE FROM dialog_settings_members WHERE session_id=?1",
                [dest],
            )?;
            tx.execute("DELETE FROM sessions WHERE id=?1", [dest])?;
        }
        let closed: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM group_closed_scopes WHERE chat_id=?1 AND thread_id=?2)",
            params![target.chat_id, target.thread_id],
            |r| r.get(0),
        )?;
        anyhow::ensure!(!closed, "destination closed");
        tx.execute("DELETE FROM group_bindings WHERE session_id=?1", [session])?;
        tx.execute("UPDATE sessions SET chat_id=?2,thread_id=?3,manual_generation=manual_generation+1,question_epoch=question_epoch+1,updated_at=?4 WHERE id=?1",params![session,target.chat_id,target.thread_id,now_string()])?;
        // Presentation provenance follows the same session in this transaction.
        // Empty destination slots may still have stale scope-keyed metadata.
        for prefix in ["session_title_owner", "session_title_created"] {
            let from = format!("{prefix}:{}:{}", source.chat_id, source.thread_id);
            let to = format!("{prefix}:{}:{}", target.chat_id, target.thread_id);
            tx.execute("DELETE FROM bot_state WHERE key=?1", [&to])?;
            tx.execute(
                "UPDATE bot_state SET key=?2 WHERE key=?1",
                params![from, to],
            )?;
        }
        tx.execute(
            "UPDATE question_sets_v2 SET revoked=1 WHERE session_id=?1",
            [session],
        )?;
        tx.execute(
            "INSERT INTO group_closed_scopes VALUES(?1,?2,?3,?4)",
            params![source.chat_id, source.thread_id, owner, id],
        )?;
        tx.execute(
            "INSERT INTO group_bindings VALUES(?1,?2,?3,?4,?5)",
            params![target.chat_id, target.thread_id, session, owner, epoch + 1],
        )?;
        Self::transfer_settings(&tx, session, &source_settings)?;
        let receipt = json!({"transferId":id,"status":"moved","sessionId":session,"threadId":thread,"sourceScope":p.source_scope,"targetScope":p.target_scope,"bindingEpoch":epoch+1,"ownerId":owner});
        tx.execute(
            "INSERT INTO group_transfers VALUES(?1,?2,?3)",
            params![id, identity, serde_json::to_string(&receipt)?],
        )?;
        tx.commit()?;
        Ok(receipt)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn defaults() -> SessionDefaults {
        SessionDefaults {
            cwd: std::env::temp_dir(),
            model: None,
            reasoning_effort: None,
            session_prompt: None,
            sandbox_mode: "read-only".into(),
            approval_policy: "never".into(),
            search_mode: SearchMode::Disabled,
            add_dirs: vec![],
        }
    }
    fn transfer(
        source: SessionKey,
        target: SessionKey,
        id: i64,
        epoch: i64,
    ) -> crate::group::Control {
        serde_json::from_value(json!({"version":1,"requestNonce":Uuid::now_v7(),"ownerId":100,"kind":"transfer","params":{"sourceScope":format!("{}:{}",source.chat_id,source.thread_id),"targetScope":format!("{}:{}",target.chat_id,target.thread_id),"expectedSessionId":id,"expectedBindingEpoch":epoch,"transferId":Uuid::now_v7()}})).unwrap()
    }
    #[test]
    fn group_authority_preserves_author_and_does_not_create_global_user() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let store = Store::open(tmp.path(), &[100], &defaults()).unwrap();
        let key = SessionKey::new(-100, Some(7));
        let bound = store.group_bind(key, 100, &defaults()).unwrap();
        let input = Input {
            version: 1,
            grant_id: Uuid::now_v7().to_string(),
            owner_id: 100,
            author_id: 200,
            scope: "-100:7".into(),
            binding_epoch: bound["groupEpoch"].as_i64().unwrap(),
            policy_version: 1,
            material_receipt: Uuid::now_v7().to_string(),
        };
        store.admit_group_authority(1, &input).unwrap();
        assert_eq!(store.input_authority_owner(Some(1), key, 200).unwrap(), 100);
        assert!(store.get_user(200).unwrap().is_none());
        assert!(store.input_authority_owner(Some(1), key, 201).is_err());
        assert!(
            store
                .input_authority_owner(Some(1), SessionKey::new(-101, Some(7)), 200)
                .is_err()
        );
        assert!(store.admit_group_authority(2, &input).is_err());
        let mut stale = input.clone();
        stale.grant_id = Uuid::now_v7().to_string();
        stale.material_receipt = Uuid::now_v7().to_string();
        stale.binding_epoch += 1;
        assert!(store.admit_group_authority(3, &stale).is_err());
        let session = store.get_session(key).unwrap().unwrap();
        let req = TurnRequest {
            session_key: key,
            from_user_id: 200,
            prompt: "material".into(),
            runtime_instructions: None,
            attachments: vec![],
            review_mode: None,
            override_search_mode: None,
        };
        let turn = store.record_turn_started(session.id, &req).unwrap();
        store.link_group_turn_authority(1, turn).unwrap();
        let (author,owner):(i64,i64)=store.conn.lock().unwrap().query_row("SELECT t.from_user_id,a.owner_id FROM turns t JOIN group_turn_authority a ON a.turn_id=t.id WHERE t.id=?1",[turn],|r|Ok((r.get(0)?,r.get(1)?))).unwrap();
        assert_eq!((author, owner), (200, 100));
    }
    #[test]
    fn transfer_moves_same_session_once_fences_source_and_manual_duplicates_after_restart() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let store = Store::open(tmp.path(), &[100], &defaults()).unwrap();
        let source = SessionKey::new(100, Some(4));
        let target = SessionKey::new(-100, None);
        let old = store.ensure_session(source, 100, &defaults()).unwrap();
        store
            .attach_session_codex_thread(source, "native-exact")
            .unwrap();
        let current = store.group_session(source, 100).unwrap();
        store.group_bind(target, 100, &defaults()).unwrap();
        let control = transfer(
            source,
            target,
            old.id,
            current["bindingEpoch"].as_i64().unwrap(),
        );
        let receipt = store.group_transfer(&control, 0).unwrap();
        assert_eq!(receipt["status"], "moved");
        assert_eq!(store.get_session(target).unwrap().unwrap().id, old.id);
        assert!(store.get_session(source).unwrap().is_none());
        assert!(store.ensure_session(source, 100, &defaults()).is_err());
        assert_eq!(store.group_transfer(&control, 0).unwrap(), receipt);
        let other = SessionKey::new(-200, None);
        store.ensure_session(other, 100, &defaults()).unwrap();
        assert!(
            store
                .attach_session_codex_thread(other, "native-exact")
                .is_err()
        );
        assert_eq!(
            store
                .attach_catalog_thread(other, 100, "native-exact", 0, true)
                .unwrap(),
            "unsupported"
        );
        store.release_instance_lock().unwrap();
        drop(store);
        let store = Store::open(tmp.path(), &[100], &defaults()).unwrap();
        assert_eq!(
            store
                .group_transfer_status(control.params.transfer_id.as_deref().unwrap())
                .unwrap(),
            receipt
        );
        assert!(store.ensure_session(source, 100, &defaults()).is_err());
    }
    #[test]
    fn transfer_moves_title_provenance_atomically_without_stale_target_or_retry_overwrite() {
        for explicit in [Some("Материалы пользователя"), None] {
            let tmp = tempfile::NamedTempFile::new().unwrap();
            let store = Store::open(tmp.path(), &[100], &defaults()).unwrap();
            let source = SessionKey::new(100, Some(4));
            let target = SessionKey::new(-100, None);
            let old = store.ensure_session(source, 100, &defaults()).unwrap();
            store
                .attach_session_codex_thread(source, "native-exact")
                .unwrap();
            store.reset_auto_session_title(source).unwrap();
            if let Some(title) = explicit {
                store.set_explicit_session_title(source, title).unwrap();
            }
            store.group_bind(target, 100, &defaults()).unwrap();
            store
                .set_explicit_session_title(target, "Stale destination")
                .unwrap();
            let birth = "2026-12-18T00:00:00Z";
            store
                .save_bot_state("session_title_created:100:4", birth)
                .unwrap();
            store
                .save_bot_state("session_title_created:-100:0", "2026-01-01T00:00:00Z")
                .unwrap();
            let epoch = store.group_session(source, 100).unwrap()["bindingEpoch"]
                .as_i64()
                .unwrap();
            let control = transfer(source, target, old.id, epoch);
            store.conn.lock().unwrap().execute_batch("CREATE TRIGGER reject_transfer BEFORE INSERT ON group_transfers BEGIN SELECT RAISE(ABORT,'fixture commit rejected'); END;").unwrap();
            assert!(store.group_transfer(&control, 0).is_err());
            assert_eq!(store.session_title_created_at(source).unwrap(), birth);
            assert_eq!(
                store.explicit_session_title(target).unwrap().as_deref(),
                Some("Stale destination")
            );
            store
                .conn
                .lock()
                .unwrap()
                .execute_batch("DROP TRIGGER reject_transfer")
                .unwrap();
            let receipt = store.group_transfer(&control, 0).unwrap();
            assert_eq!(
                store.explicit_session_title(target).unwrap().as_deref(),
                explicit
            );
            assert!(store.explicit_session_title(source).unwrap().is_none());
            assert!(
                store
                    .bot_state_value("session_title_created:100:4")
                    .unwrap()
                    .is_none()
            );
            assert_eq!(store.session_title_created_at(target).unwrap(), birth);
            store.release_instance_lock().unwrap();
            drop(store);
            let store = Store::open(tmp.path(), &[100], &defaults()).unwrap();
            assert_eq!(
                store.explicit_session_title(target).unwrap().as_deref(),
                explicit
            );
            assert_eq!(store.session_title_created_at(target).unwrap(), birth);
            store
                .set_explicit_session_title(target, "Later human name")
                .unwrap();
            assert_eq!(store.group_transfer(&control, 0).unwrap(), receipt);
            assert_eq!(
                store.explicit_session_title(target).unwrap().as_deref(),
                Some("Later human name")
            );
        }
    }

    #[test]
    fn group_new_is_idle_only_increments_authority_epoch_and_retains_remote_history() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let store = Store::open(tmp.path(), &[100], &defaults()).unwrap();
        let key = SessionKey::new(-100, None);
        let bound = store.group_bind(key, 100, &defaults()).unwrap();
        store
            .attach_session_codex_thread(key, "old-remote")
            .unwrap();
        store.set_session_busy(key, true).unwrap();
        assert!(store.group_new_session(key, 100).is_err());
        store.set_session_busy(key, false).unwrap();
        let new = store.group_new_session(key, 100).unwrap();
        assert_eq!(new["sessionId"], bound["sessionId"]);
        assert_eq!(new["groupEpoch"], 2);
        assert!(new["threadId"].is_null());
        assert!(store.get_session(key).unwrap().unwrap().force_fresh_thread);
        let other = SessionKey::new(-200, None);
        store.ensure_session(other, 100, &defaults()).unwrap();
        assert_eq!(
            store
                .attach_catalog_thread(other, 100, "old-remote", 0, true)
                .unwrap(),
            "attached"
        );
    }

    #[test]
    fn transfer_rejects_busy_conflicting_stale_or_unknown_without_mutation() {
        for reason in ["busy", "occupied", "stale", "unknown"] {
            let tmp = tempfile::NamedTempFile::new().unwrap();
            let store = Store::open(tmp.path(), &[100], &defaults()).unwrap();
            let source = SessionKey::new(100, Some(4));
            let target = SessionKey::new(-100, None);
            let old = store.ensure_session(source, 100, &defaults()).unwrap();
            store
                .attach_session_codex_thread(source, "native-exact")
                .unwrap();
            let epoch = store.group_session(source, 100).unwrap()["bindingEpoch"]
                .as_i64()
                .unwrap();
            let mut control = transfer(source, target, old.id, epoch);
            match reason {
                "busy" => store.set_session_busy(source, true).unwrap(),
                "occupied" => {
                    store.ensure_session(target, 100, &defaults()).unwrap();
                    store.attach_session_codex_thread(target, "other").unwrap();
                }
                "stale" => control.params.expected_binding_epoch = Some(epoch + 1),
                _ => {
                    let update:crate::telegram::Update=serde_json::from_value(json!({"update_id":1,"message":{"message_id":1,"chat":{"id":100,"type":"private"},"message_thread_id":4,"from":{"id":100,"is_bot":false,"first_name":"Owner"},"text":"pending"}})).unwrap();
                    store.admit_update(&update).unwrap();
                }
            }
            assert!(store.group_transfer(&control, 0).is_err(), "{reason}");
            assert_eq!(store.get_session(source).unwrap().unwrap().id, old.id);
            assert!(!store.group_scope_closed(source).unwrap());
        }
    }
}
