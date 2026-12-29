//! Explicit two-address membership. A provider ID alone never authorizes duplicates.
use super::*;
use crate::group::{Control, scope};
use serde_json::{Value, json};

impl Store {
    pub(super) fn init_shared_dialog_schema(&self) -> Result<()> {
        self.conn.lock().unwrap().execute_batch("CREATE TABLE IF NOT EXISTS shared_dialog_links(
            link_id TEXT PRIMARY KEY,request TEXT NOT NULL,receipt TEXT NOT NULL,
            source_scope TEXT NOT NULL UNIQUE,target_scope TEXT NOT NULL UNIQUE,
            source_session_id INTEGER NOT NULL UNIQUE REFERENCES sessions(id),
            target_session_id INTEGER NOT NULL UNIQUE REFERENCES sessions(id),
            owner_id INTEGER NOT NULL,thread_id TEXT NOT NULL UNIQUE,cwd TEXT NOT NULL,
            lane_session_id INTEGER REFERENCES sessions(id),lane_state TEXT NOT NULL DEFAULT 'idle');
            CREATE TABLE IF NOT EXISTS shared_dialog_claims(
            update_id INTEGER PRIMARY KEY REFERENCES incoming_updates(update_id),
            link_id TEXT NOT NULL REFERENCES shared_dialog_links(link_id),
            session_id INTEGER NOT NULL REFERENCES sessions(id),state TEXT NOT NULL,instance_id TEXT NOT NULL);
            CREATE TRIGGER IF NOT EXISTS shared_thread_no_third_update BEFORE UPDATE OF codex_thread_id ON sessions
            WHEN EXISTS(SELECT 1 FROM shared_dialog_links l WHERE l.thread_id=new.codex_thread_id AND new.id NOT IN(l.source_session_id,l.target_session_id))
            BEGIN SELECT RAISE(ABORT,'shared thread membership required'); END;
            CREATE TRIGGER IF NOT EXISTS shared_thread_no_third_insert BEFORE INSERT ON sessions
            WHEN EXISTS(SELECT 1 FROM shared_dialog_links l WHERE l.thread_id=new.codex_thread_id AND new.id NOT IN(l.source_session_id,l.target_session_id))
            BEGIN SELECT RAISE(ABORT,'shared thread membership required'); END;
            CREATE TRIGGER IF NOT EXISTS shared_session_immutable BEFORE UPDATE ON sessions
            WHEN EXISTS(SELECT 1 FROM shared_dialog_links l WHERE old.id IN(l.source_session_id,l.target_session_id))
            AND (new.chat_id IS NOT old.chat_id OR new.thread_id IS NOT old.thread_id OR new.creator_user_id IS NOT old.creator_user_id
            OR new.codex_thread_id IS NOT old.codex_thread_id OR new.cwd IS NOT old.cwd OR new.force_fresh_thread IS NOT old.force_fresh_thread
            OR new.manual_generation IS NOT old.manual_generation OR new.model IS NOT old.model OR new.reasoning_effort IS NOT old.reasoning_effort
            OR new.session_prompt IS NOT old.session_prompt OR new.sandbox_mode IS NOT old.sandbox_mode OR new.approval_policy IS NOT old.approval_policy
            OR new.search_mode IS NOT old.search_mode OR new.add_dirs_json IS NOT old.add_dirs_json OR new.service_tier IS NOT old.service_tier
            OR new.collaboration_mode IS NOT old.collaboration_mode)
            BEGIN SELECT RAISE(ABORT,'linked session mutation unsupported'); END;
            CREATE TRIGGER IF NOT EXISTS shared_group_no_delete BEFORE DELETE ON group_bindings
            WHEN EXISTS(SELECT 1 FROM shared_dialog_links WHERE target_session_id=old.session_id)
            BEGIN SELECT RAISE(ABORT,'linked group mutation unsupported'); END;
            CREATE TRIGGER IF NOT EXISTS shared_group_immutable BEFORE UPDATE ON group_bindings
            WHEN EXISTS(SELECT 1 FROM shared_dialog_links WHERE target_session_id=old.session_id)
            BEGIN SELECT RAISE(ABORT,'linked group mutation unsupported'); END;")?;
        Ok(())
    }

    pub(super) fn recover_shared_dialogs(&self) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute("UPDATE shared_dialog_claims SET state='unknown' WHERE state!='settled' AND instance_id!=?1",[&self.instance_id])?;
        conn.execute("UPDATE shared_dialog_links SET lane_state='unknown' WHERE EXISTS(SELECT 1 FROM shared_dialog_claims c WHERE c.link_id=shared_dialog_links.link_id AND c.state='unknown')",[])?;
        Ok(())
    }

    pub fn session_is_shared(&self, key: SessionKey) -> Result<bool> {
        Ok(self.conn.lock().unwrap().query_row("SELECT EXISTS(SELECT 1 FROM shared_dialog_links l JOIN sessions s ON s.id IN(l.source_session_id,l.target_session_id) WHERE s.chat_id=?1 AND s.thread_id=?2)",params![key.chat_id,key.thread_id],|r|r.get(0))?)
    }

    pub fn shared_status(&self, id: &str, owner: i64) -> Result<Value> {
        let conn = self.conn.lock().unwrap();
        let row: Option<(i64, String)> = conn
            .query_row(
                "SELECT owner_id,receipt FROM shared_dialog_links WHERE link_id=?1 AND NOT EXISTS(SELECT 1 FROM shared_private_links p WHERE p.link_id=?1)",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        match row {
            Some((actual, receipt)) => {
                anyhow::ensure!(owner == actual, "shared owner differs");
                Ok(serde_json::from_str(&receipt)?)
            }
            None => Ok(json!({"linkId":id,"status":"absent"})),
        }
    }

    pub fn shared_session(&self, key: SessionKey, owner: i64) -> Result<Value> {
        let conn = self.conn.lock().unwrap();
        let row:Option<(i64,String,String,Option<i64>)>=conn.query_row("SELECT l.owner_id,l.receipt,l.lane_state,l.lane_session_id FROM shared_dialog_links l JOIN sessions s ON s.id IN(l.source_session_id,l.target_session_id) WHERE s.chat_id=?1 AND s.thread_id=?2 AND NOT EXISTS(SELECT 1 FROM shared_private_links p WHERE p.link_id=l.link_id)",params![key.chat_id,key.thread_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
        let Some((actual, receipt, state, lane)) = row else {
            return Ok(json!({"status":"absent"}));
        };
        anyhow::ensure!(actual == owner, "shared owner differs");
        let mut result: Value = serde_json::from_str(&receipt)?;
        result["laneStatus"] = json!(state);
        result["initiatingSessionId"] = json!(lane);
        let address:Option<String>=lane.map(|id|conn.query_row("SELECT CAST(chat_id AS TEXT)||':'||CAST(thread_id AS TEXT) FROM sessions WHERE id=?1",[id],|r|r.get(0))).transpose()?;
        result["initiatingScope"] = json!(address);
        Ok(result)
    }

    pub fn link_shared(&self, request: &Control, update_id: i64) -> Result<Value> {
        request.validate()?;
        anyhow::ensure!(request.kind == "linkShared", "expected linkShared control");
        let p = &request.params;
        let id = p.link_id.as_deref().context("missing link ID")?;
        let source = scope(p.source_scope.as_deref().context("missing source")?)?;
        let target = scope(p.target_scope.as_deref().context("missing target")?)?;
        anyhow::ensure!(
            source.chat_id == request.owner_id && source.thread_id >= 0 && target.chat_id < 0,
            "invalid shared scopes"
        );
        let identity = serde_json::to_string(&json!({"owner":request.owner_id,"params":p}))?;
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let known: Option<(String, String)> = tx
            .query_row(
                "SELECT request,receipt FROM shared_dialog_links WHERE link_id=?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        if let Some((old, receipt)) = known {
            anyhow::ensure!(old == identity, "shared identity changed");
            return Ok(serde_json::from_str(&receipt)?);
        }
        let (sid,owner,epoch,thread,cwd):(i64,i64,i64,String,String)=tx.query_row("SELECT id,creator_user_id,manual_generation,codex_thread_id,cwd FROM sessions WHERE chat_id=?1 AND thread_id=?2 AND busy=0",params![source.chat_id,source.thread_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)))?;
        let (tid,towner,tepoch,group_epoch,tcwd):(i64,i64,i64,i64,String)=tx.query_row("SELECT s.id,s.creator_user_id,s.manual_generation,g.binding_epoch,s.cwd FROM sessions s JOIN group_bindings g ON g.session_id=s.id AND g.owner_id=s.creator_user_id WHERE s.chat_id=?1 AND s.thread_id=?2 AND s.busy=0 AND s.codex_thread_id IS NULL",params![target.chat_id,target.thread_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)))?;
        anyhow::ensure!(
            owner == request.owner_id
                && towner == owner
                && Some(sid) == p.expected_session_id
                && Some(epoch) == p.expected_binding_epoch
                && Some(tid) == p.expected_target_session_id
                && Some(tepoch) == p.expected_target_binding_epoch
                && Some(group_epoch) == p.expected_group_epoch
                && Some(thread.as_str()) == p.expected_thread_id.as_deref()
                && Some(cwd.as_str()) == p.expected_cwd.as_deref()
                && tcwd == cwd,
            "shared binding changed"
        );
        Self::qualify_fresh_group_target(
            &tx,
            target,
            tid,
            owner,
            tepoch,
            group_epoch,
            &cwd,
            update_id,
        )?;
        let conflict:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM shared_dialog_links WHERE source_session_id IN(?1,?2) OR target_session_id IN(?1,?2)) OR EXISTS(SELECT 1 FROM sessions WHERE codex_thread_id=?3 AND id!=?1)",params![sid,tid,thread],|r|r.get(0))?;
        anyhow::ensure!(!conflict, "shared destination occupied or duplicate");
        for (key, session) in [(source, sid), (target, tid)] {
            Self::group_scope_uncertainty(&tx, key, update_id)?;
            let held:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM incoming_updates WHERE update_id!=?3 AND status IN ('received','processing','queued','steering','answering','started','undetermined','question_saved') AND COALESCE(json_extract(payload_json,'$.message.chat.id'),json_extract(payload_json,'$.callback_query.message.chat.id'))=?1 AND COALESCE(json_extract(payload_json,'$.message.message_thread_id'),json_extract(payload_json,'$.callback_query.message.message_thread_id'),0)=?2) OR EXISTS(SELECT 1 FROM turns WHERE session_id=?4 AND status='running') OR EXISTS(SELECT 1 FROM question_sets_v2 q JOIN question_items_v2 i ON i.token=q.token WHERE q.session_id=?4 AND q.revoked=0 AND i.answer IS NULL) OR EXISTS(SELECT 1 FROM group_closed_scopes WHERE chat_id=?1 AND thread_id=?2) OR EXISTS(SELECT 1 FROM owner_stop_intents WHERE session_id=?4 AND (provider_turn IS NULL OR quiesced_at IS NULL))",params![key.chat_id,key.thread_id,update_id,session],|r|r.get(0))?;
            anyhow::ensure!(!held, "scope has pending, closed or unknown work");
        }
        let source_settings = Self::settings_for_session(&tx, sid)?;
        // Only this qualified transaction can introduce the second membership.
        tx.execute("UPDATE sessions SET codex_thread_id=?2,force_fresh_thread=0,manual_generation=manual_generation+1,question_epoch=question_epoch+1,model=(SELECT model FROM sessions WHERE id=?3),reasoning_effort=(SELECT reasoning_effort FROM sessions WHERE id=?3),session_prompt=(SELECT session_prompt FROM sessions WHERE id=?3),sandbox_mode=(SELECT sandbox_mode FROM sessions WHERE id=?3),approval_policy=(SELECT approval_policy FROM sessions WHERE id=?3),search_mode=(SELECT search_mode FROM sessions WHERE id=?3),add_dirs_json=(SELECT add_dirs_json FROM sessions WHERE id=?3),service_tier=(SELECT service_tier FROM sessions WHERE id=?3),collaboration_mode=(SELECT collaboration_mode FROM sessions WHERE id=?3) WHERE id=?1",params![tid,thread,sid])?;
        tx.execute(
            "UPDATE group_bindings SET binding_epoch=binding_epoch+1 WHERE session_id=?1",
            [tid],
        )?;
        let receipt = json!({"status":"linked","linkId":id,"ownerId":owner,"sourceScope":p.source_scope,"targetScope":p.target_scope,"sourceSessionId":sid,"targetSessionId":tid,"sourceBindingEpoch":epoch,"targetBindingEpoch":tepoch+1,"groupEpoch":group_epoch+1,"threadId":thread,"cwd":cwd});
        tx.execute("INSERT INTO shared_dialog_links(link_id,request,receipt,source_scope,target_scope,source_session_id,target_session_id,owner_id,thread_id,cwd) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",params![id,identity,serde_json::to_string(&receipt)?,p.source_scope,p.target_scope,sid,tid,owner,thread,cwd])?;
        Self::share_settings(&tx, sid, tid, &source_settings)?;
        tx.commit()?;
        Ok(receipt)
    }

    /// Claim before preparation/steering/queueing. Both addresses serialize on this transaction.
    pub fn claim_shared_input(
        &self,
        key: SessionKey,
        author: i64,
        update: i64,
    ) -> Result<&'static str> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let row:Option<(String,i64,i64,Option<i64>,String)>=tx.query_row("SELECT l.link_id,s.id,l.owner_id,l.lane_session_id,l.lane_state FROM shared_dialog_links l JOIN sessions s ON s.id IN(l.source_session_id,l.target_session_id) WHERE s.chat_id=?1 AND s.thread_id=?2",params![key.chat_id,key.thread_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).optional()?;
        let Some((link, session, owner, lane, state)) = row else {
            return Ok("unlinked");
        };
        let payload: Option<String> = tx.query_row("SELECT payload_json FROM incoming_updates WHERE update_id=?1 AND status='processing' AND instance_id=?2 AND COALESCE(json_extract(payload_json,'$.message.chat.id'),json_extract(payload_json,'$.callback_query.message.chat.id'))=?3 AND COALESCE(json_extract(payload_json,'$.message.message_thread_id'),json_extract(payload_json,'$.callback_query.message.message_thread_id'),0)=?4 AND COALESCE(json_extract(payload_json,'$.message.from.id'),json_extract(payload_json,'$.callback_query.from.id'))=?5",params![update,self.instance_id,key.chat_id,key.thread_id,author],|r|r.get(0)).optional()?;
        let payload = payload.context("shared input scope/author/state changed")?;
        if let Some(receipt) = Self::private_link(&tx, &link)? {
            let input: crate::telegram::Update = serde_json::from_str(&payload)?;
            let question =
                input.brazikai_question_reply.is_some() || input.callback_query.is_some();
            let Some(input) = input.brazikai_shared_private_input else {
                return Ok("denied");
            };
            if input.actor_id != author || !Self::private_input_matches(&receipt, &input, session) {
                return Ok("denied");
            }
            if state == "busy" && !question {
                let already_claimed: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM shared_dialog_claims WHERE update_id=?1 AND link_id=?2 AND session_id=?3 AND state='active')",
                    params![update, link, session], |r| r.get(0),
                )?;
                if !already_claimed {
                    return Ok("busy");
                }
            }
        } else {
            anyhow::ensure!(
                key.chat_id < 0 || (key.chat_id == owner && author == owner),
                "private shared owner differs"
            );
        }
        if key.chat_id < 0 && author != owner {
            let granted:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM group_input_authority a JOIN group_bindings g ON g.session_id=a.session_id AND g.binding_epoch=a.binding_epoch WHERE a.update_id=?1 AND a.session_id=?2 AND a.owner_id=?3 AND a.author_id=?4 AND g.owner_id=?3)",params![update,session,owner,author],|r|r.get(0))?;
            anyhow::ensure!(granted, "shared group authority changed");
        }
        if state == "unknown" {
            return Ok("unknown");
        }
        if lane.is_some_and(|active| active != session) {
            return Ok("busy");
        }
        let unknown:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM shared_dialog_claims c JOIN incoming_updates u USING(update_id) WHERE c.link_id=?1 AND (c.state='unknown' OR u.status='undetermined'))",[&link],|r|r.get(0))?;
        if unknown {
            return Ok("unknown");
        }
        tx.execute("INSERT INTO shared_dialog_claims VALUES(?1,?2,?3,'active',?4) ON CONFLICT(update_id) DO NOTHING",params![update,link,session,self.instance_id])?;
        tx.execute(
            "UPDATE shared_dialog_links SET lane_session_id=?2,lane_state='busy' WHERE link_id=?1",
            params![link, session],
        )?;
        tx.commit()?;
        Ok("accepted")
    }

    /// Dispatch-only controls settle here; queued/steered work waits for terminal publication.
    pub fn finish_shared_dispatch(&self, update: i64) -> Result<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        tx.execute("UPDATE shared_dialog_claims SET state=CASE (SELECT status FROM incoming_updates WHERE update_id=?1) WHEN 'handled' THEN 'settled' WHEN 'undetermined' THEN 'unknown' ELSE state END WHERE update_id=?1",[update])?;
        Self::refresh_shared_lanes(&tx)?;
        tx.commit()?;
        Ok(())
    }

    /// Settled turn IDs alone are insufficient: publication must have finished as well.
    pub fn finish_shared_turn(&self, update: i64, success: bool) -> Result<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let turn: Option<i64> = tx
            .query_row(
                "SELECT turn_id FROM incoming_updates WHERE update_id=?1",
                [update],
                |r| r.get(0),
            )
            .optional()?
            .flatten();
        let success = if let Some(local) = turn {
            Self::reconcile_revoked_private_terminal(&tx, update, local, &self.instance_id)?
                || success
        } else {
            success
        };
        tx.execute("UPDATE shared_dialog_claims SET state=CASE WHEN ?2 AND EXISTS(SELECT 1 FROM incoming_updates u WHERE u.update_id=shared_dialog_claims.update_id AND (u.status='settled' OR (u.status='handled' AND EXISTS(SELECT 1 FROM shared_private_links p JOIN shared_dialog_links l USING(link_id) WHERE p.link_id=shared_dialog_claims.link_id AND p.revoked=1 AND l.target_session_id=shared_dialog_claims.session_id)))) THEN 'settled' ELSE 'unknown' END WHERE update_id=?1 OR (?3 IS NOT NULL AND update_id IN(SELECT update_id FROM incoming_updates WHERE turn_id=?3))",params![update,success,turn])?;
        Self::refresh_shared_lanes(&tx)?;
        tx.commit()?;
        Ok(())
    }

    pub(super) fn refresh_shared_lanes(tx: &rusqlite::Transaction<'_>) -> Result<()> {
        tx.execute("UPDATE shared_dialog_links SET lane_state='unknown' WHERE EXISTS(SELECT 1 FROM shared_dialog_claims c WHERE c.link_id=shared_dialog_links.link_id AND c.state='unknown')",[])?;
        tx.execute("UPDATE shared_dialog_links SET lane_state='unknown' WHERE EXISTS(SELECT 1 FROM owner_stop_intents o WHERE o.session_id IN(source_session_id,target_session_id) AND (o.provider_turn IS NULL OR o.quiesced_at IS NULL)) AND NOT EXISTS(SELECT 1 FROM shared_dialog_claims c WHERE c.link_id=shared_dialog_links.link_id AND c.state='active')",[])?;
        tx.execute("UPDATE shared_dialog_links SET lane_session_id=NULL,lane_state='idle' WHERE lane_state!='unknown' AND NOT EXISTS(SELECT 1 FROM shared_dialog_claims c WHERE c.link_id=shared_dialog_links.link_id AND c.state!='settled') AND NOT EXISTS(SELECT 1 FROM question_sets_v2 q JOIN question_items_v2 i ON i.token=q.token WHERE q.session_id IN(source_session_id,target_session_id) AND q.revoked=0 AND i.answer IS NULL)",[])?;
        Ok(())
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
    fn fixture() -> (
        tempfile::NamedTempFile,
        Store,
        Control,
        SessionKey,
        SessionKey,
    ) {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let store = Store::open(tmp.path(), &[100], &defaults()).unwrap();
        let source = SessionKey::new(100, None);
        let target = SessionKey::new(-100, Some(7));
        let s = store.ensure_session(source, 100, &defaults()).unwrap();
        store
            .attach_session_codex_thread(source, "native-same")
            .unwrap();
        let from = store.group_session(source, 100).unwrap();
        let to = store.group_bind(target, 100, &defaults()).unwrap();
        let control:Control=serde_json::from_value(json!({"version":1,"requestNonce":Uuid::now_v7(),"ownerId":100,"kind":"linkShared","params":{"linkId":Uuid::now_v7(),"sourceScope":"100:0","targetScope":"-100:7","expectedSessionId":s.id,"expectedBindingEpoch":from["bindingEpoch"],"expectedTargetSessionId":to["sessionId"],"expectedTargetBindingEpoch":to["bindingEpoch"],"expectedGroupEpoch":to["groupEpoch"],"expectedThreadId":"native-same","expectedCwd":defaults().cwd}})).unwrap();
        (tmp, store, control, source, target)
    }
    fn input(store: &Store, id: i64, key: SessionKey) {
        let update=serde_json::from_value(json!({"update_id":id,"message":{"message_id":id,"from":{"id":100,"is_bot":false,"first_name":"Owner"},"chat":{"id":key.chat_id,"type":if key.chat_id>0 {"private"} else {"supergroup"}},"message_thread_id":key.thread_id,"text":"request"}})).unwrap();
        store.admit_update(&update).unwrap();
        store.begin_update(id).unwrap();
    }
    fn turn(store: &Store, id: i64, key: SessionKey) -> i64 {
        store.mark_update_queued(id).unwrap();
        let session = store.get_session(key).unwrap().unwrap();
        let req = TurnRequest {
            session_key: key,
            from_user_id: 100,
            prompt: "request".into(),
            runtime_instructions: None,
            attachments: vec![],
            review_mode: None,
            override_search_mode: None,
        };
        let turn = store.record_turn_started(session.id, &req).unwrap();
        store.link_update_turn(id, turn).unwrap();
        turn
    }
    #[test]
    fn qualified_link_keeps_both_keys_epochs_history_and_exact_idempotence() {
        let (_tmp, store, c, source, target) = fixture();
        let original = store.get_session(source).unwrap().unwrap();
        let receipt = store.link_shared(&c, 0).unwrap();
        assert_eq!(
            receipt["targetBindingEpoch"],
            c.params.expected_target_binding_epoch.unwrap() + 1
        );
        assert_eq!(
            receipt["groupEpoch"],
            c.params.expected_group_epoch.unwrap() + 1
        );
        assert_eq!(
            receipt["sourceBindingEpoch"],
            c.params.expected_binding_epoch.unwrap()
        );
        assert_eq!(store.get_session(source).unwrap().unwrap().id, original.id);
        assert_eq!(store.get_session(source).unwrap().unwrap().key, source);
        assert_eq!(
            store.get_session(target).unwrap().unwrap().codex_thread_id,
            original.codex_thread_id
        );
        assert!(!store.group_scope_closed(source).unwrap());
        let mut retry = c.clone();
        retry.request_nonce = Uuid::now_v7().to_string();
        assert_eq!(store.link_shared(&retry, 0).unwrap(), receipt);
        assert_eq!(
            store
                .shared_status(c.params.link_id.as_deref().unwrap(), 100)
                .unwrap(),
            receipt
        );
        assert!(
            store
                .shared_status(c.params.link_id.as_deref().unwrap(), 101)
                .is_err()
        );
        retry.params.expected_thread_id = Some("changed".into());
        assert!(store.link_shared(&retry, 0).is_err());
    }
    #[test]
    fn link_rechecks_every_immutable_identity_and_idle_boundary_without_mutation() {
        for reason in [
            "source_epoch",
            "target_epoch",
            "group_epoch",
            "source_id",
            "target_id",
            "thread",
            "cwd",
            "owner",
            "busy_source",
            "busy_target",
            "unknown",
            "question",
            "history",
            "unknown_stop",
        ] {
            let (_tmp, store, mut c, source, target) = fixture();
            match reason {
                "source_epoch" => c.params.expected_binding_epoch = Some(999),
                "target_epoch" => c.params.expected_target_binding_epoch = Some(999),
                "group_epoch" => c.params.expected_group_epoch = Some(999),
                "source_id" => c.params.expected_session_id = Some(999),
                "target_id" => c.params.expected_target_session_id = Some(999),
                "thread" => c.params.expected_thread_id = Some("wrong".into()),
                "cwd" => c.params.expected_cwd = Some("wrong".into()),
                "owner" => c.owner_id = 101,
                "busy_source" => store.set_session_busy(source, true).unwrap(),
                "busy_target" => store.set_session_busy(target, true).unwrap(),
                "unknown" => {
                    input(&store, 1, source);
                    store.finish_update_dispatch(1, false).unwrap();
                }
                "unknown_stop" => {
                    let sid = store.get_session(source).unwrap().unwrap().id;
                    store.conn.lock().unwrap().execute("INSERT INTO owner_stop_intents(turn_id,session_id,owner,chat_id,topic,stop_update,requested_at) VALUES(99,?1,100,100,0,9,'now')",[sid]).unwrap();
                }
                "question" => {
                    let sid = store.get_session(source).unwrap().unwrap().id;
                    store.conn.lock().unwrap().execute("INSERT INTO turns(id,session_id,from_user_id,prompt,status,started_at,instance_id) VALUES(1,?1,100,'q','completed','now','fixture')",[sid]).unwrap();
                    store.conn.lock().unwrap().execute("INSERT INTO question_sets_v2(token,chat_id,topic_id,owner_id,local_turn,session_id,binding_epoch,request_id,request_json,revoked) VALUES('token',100,0,100,1,?1,1,'r','{}',0)",[sid]).unwrap();
                    store.conn.lock().unwrap().execute("INSERT INTO question_items_v2(token,question_id,question_index) VALUES('token','q',0)",[]).unwrap();
                }
                _ => {
                    input(&store, 1, target);
                    turn(&store, 1, target);
                }
            }
            assert!(store.link_shared(&c, 0).is_err(), "{reason}");
            assert!(!store.session_is_shared(source).unwrap(), "{reason}");
            assert_eq!(
                store.get_session(target).unwrap().unwrap().codex_thread_id,
                None,
                "{reason}"
            );
        }
    }
    #[test]
    fn two_address_race_has_one_durable_lane_before_worker_or_provider_ack() {
        let (_tmp, store, c, source, target) = fixture();
        store.link_shared(&c, 0).unwrap();
        input(&store, 1, source);
        input(&store, 2, target);
        let barrier = std::sync::Barrier::new(2);
        let result = std::thread::scope(|scope| {
            let first = scope.spawn(|| {
                barrier.wait();
                store.claim_shared_input(source, 100, 1).unwrap()
            });
            let second = scope.spawn(|| {
                barrier.wait();
                store.claim_shared_input(target, 100, 2).unwrap()
            });
            (first.join().unwrap(), second.join().unwrap())
        });
        assert!(result == ("accepted", "busy") || result == ("busy", "accepted"));
        assert!(!store.get_session(source).unwrap().unwrap().busy);
        assert!(!store.get_session(target).unwrap().unwrap().busy);
        assert_eq!(
            store
                .conn
                .lock()
                .unwrap()
                .query_row("SELECT count(*) FROM shared_dialog_claims", [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            1
        );
    }
    #[test]
    fn terminal_publication_and_same_address_steer_hold_lane_and_late_finish_cannot_free_successor()
    {
        let (_tmp, store, c, source, target) = fixture();
        store.link_shared(&c, 0).unwrap();
        input(&store, 1, source);
        assert_eq!(
            store.claim_shared_input(source, 100, 1).unwrap(),
            "accepted"
        );
        let t = turn(&store, 1, source);
        input(&store, 2, source);
        assert_eq!(
            store.claim_shared_input(source, 100, 2).unwrap(),
            "accepted"
        );
        store.begin_update_steer(2, t).unwrap();
        store.accept_update_steer(2).unwrap();
        store.record_turn_finished(t, "completed", None).unwrap();
        input(&store, 3, target);
        assert_eq!(store.claim_shared_input(target, 100, 3).unwrap(), "busy");
        store.finish_update_dispatch(3, true).unwrap();
        store.finish_shared_dispatch(3).unwrap();
        store.finish_shared_turn(1, true).unwrap();
        input(&store, 4, target);
        assert_eq!(
            store.claim_shared_input(target, 100, 4).unwrap(),
            "accepted"
        );
        let next = turn(&store, 4, target);
        store.finish_shared_turn(1, true).unwrap();
        input(&store, 5, source);
        assert_eq!(store.claim_shared_input(source, 100, 5).unwrap(), "busy");
        store.record_turn_finished(next, "completed", None).unwrap();
        store.finish_shared_turn(4, true).unwrap();
        assert_eq!(
            store.shared_session(source, 100).unwrap()["laneStatus"],
            "idle"
        );
    }
    #[test]
    fn restart_and_unknown_steer_hold_both_addresses_without_replay() {
        let (tmp, store, c, source, target) = fixture();
        store.link_shared(&c, 0).unwrap();
        input(&store, 1, source);
        store.claim_shared_input(source, 100, 1).unwrap();
        // A second process may fail its lock check but must not mutate this live lane.
        assert!(Store::open(tmp.path(), &[100], &defaults()).is_err());
        assert_eq!(
            store.shared_session(source, 100).unwrap()["laneStatus"],
            "busy"
        );
        store.release_instance_lock().unwrap();
        drop(store);
        let store = Store::open(tmp.path(), &[100], &defaults()).unwrap();
        assert_eq!(
            store
                .shared_status(c.params.link_id.as_deref().unwrap(), 100)
                .unwrap()["status"],
            "linked"
        );
        for (id, key) in [(2, source), (3, target)] {
            input(&store, id, key);
            assert_eq!(store.claim_shared_input(key, 100, id).unwrap(), "unknown");
        }
        assert_eq!(
            store
                .conn
                .lock()
                .unwrap()
                .query_row("SELECT count(*) FROM turns", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            0
        );
    }
    #[test]
    fn linked_mutations_duplicate_attach_and_third_membership_are_rejected() {
        let (_tmp, store, c, source, target) = fixture();
        store.link_shared(&c, 0).unwrap();
        let original = store.get_session(source).unwrap().unwrap();
        for key in [source, target] {
            assert!(store.clear_session_conversation(key).is_err());
            assert!(store.apply_session_template(key, &original).is_err());
            assert!(
                store
                    .set_session_cwd(key, Path::new("/another-project"))
                    .is_err()
            );
            assert!(store.set_session_model(key, Some("changed")).is_err());
            assert!(
                store
                    .set_session_codex_thread(key, "different-native")
                    .is_err()
            );
            assert!(
                store
                    .attach_session_codex_thread(key, "native-same")
                    .is_err()
            );
            assert!(store.delete_session(key).is_err());
        }
        assert!(store.group_new_session(target, 100).is_err());
        let third = SessionKey::new(100, Some(9));
        store.ensure_session(third, 100, &defaults()).unwrap();
        assert!(
            store
                .set_session_codex_thread(third, "native-same")
                .is_err()
        );
        assert!(
            store
                .attach_session_codex_thread(third, "native-same")
                .is_err()
        );
        assert_eq!(
            store
                .attach_catalog_thread(third, 100, "native-same", 0, true)
                .unwrap(),
            "unsupported"
        );
        assert!(store.claim_shared_input(source, 101, 99).is_err());
        assert_eq!(
            store.get_session(source).unwrap().unwrap().codex_thread_id,
            original.codex_thread_id
        );
    }
    #[test]
    fn owner_stop_barrier_follows_only_explicit_membership_in_both_directions() {
        for from_group in [false, true] {
            let (_tmp, store, c, source, target) = fixture();
            store.link_shared(&c, 0).unwrap();
            let (origin, next) = if from_group {
                (target, source)
            } else {
                (source, target)
            };
            let session = store.get_session(origin).unwrap().unwrap().id;
            let next_session = store.get_session(next).unwrap().unwrap().id;
            let unrelated = store
                .ensure_session(SessionKey::new(100, Some(99)), 100, &defaults())
                .unwrap()
                .id;
            store.conn.lock().unwrap().execute("INSERT INTO owner_stop_intents(turn_id,session_id,owner,chat_id,topic,stop_update,thread,requested_at) VALUES(1,?1,100,?2,?3,77,'native-same','now')",params![session,origin.chat_id,origin.thread_id]).unwrap();
            assert!(store.owner_stop_note(next_session).is_err());
            assert!(store.owner_stop_note(unrelated).unwrap().is_none());
            store
                .record_owner_stop_terminal(1, "native-same", "provider-turn", "cancelled")
                .unwrap();
            assert!(store.owner_stop_note(next_session).is_err());
            store.record_owner_stop_quiesced(1).unwrap();
            let note = store.owner_stop_note(next_session).unwrap().unwrap();
            assert!(
                note.contains("NEW task")
                    && note.contains("Do not automatically continue, retry or replay")
            );
            assert!(store.owner_stop_note(unrelated).unwrap().is_none());
        }
    }
    #[test]
    fn unanswered_questions_and_unknown_steers_keep_lane_after_provider_completion() {
        for unknown in [false, true] {
            let (_tmp, store, c, source, target) = fixture();
            store.link_shared(&c, 0).unwrap();
            input(&store, 1, source);
            store.claim_shared_input(source, 100, 1).unwrap();
            let t = turn(&store, 1, source);
            let sid = store.get_session(source).unwrap().unwrap().id;
            if unknown {
                input(&store, 2, source);
                store.claim_shared_input(source, 100, 2).unwrap();
                store.begin_update_steer(2, t).unwrap();
                store.mark_update_steer_undetermined(2).unwrap();
            } else {
                store.conn.lock().unwrap().execute("INSERT INTO question_sets_v2(token,chat_id,topic_id,owner_id,local_turn,session_id,binding_epoch,request_id,request_json,revoked) VALUES('pending',100,0,100,?1,?2,1,'r','{}',0)",params![t,sid]).unwrap();
                store.conn.lock().unwrap().execute("INSERT INTO question_items_v2(token,question_id,question_index) VALUES('pending','q',0)",[]).unwrap();
            }
            store.record_turn_finished(t, "completed", None).unwrap();
            store.finish_shared_turn(1, true).unwrap();
            input(&store, 3, target);
            assert_eq!(
                store.claim_shared_input(target, 100, 3).unwrap(),
                if unknown { "unknown" } else { "busy" }
            );
        }
    }
    #[test]
    fn linked_question_revoke_is_atomic_and_legacy_generation_is_preserved() {
        for linked in [false, true] {
            let (_tmp, store, c, source, _target) = fixture();
            if linked {
                store.link_shared(&c, 0).unwrap();
            }
            let epochs = || {
                store.conn.lock().unwrap().query_row("SELECT manual_generation,question_epoch FROM sessions WHERE chat_id=100 AND thread_id=0",[],|r|Ok((r.get::<_,i64>(0)?,r.get::<_,i64>(1)?))).unwrap()
            };
            let before = epochs();
            store.revoke_question_sets(source).unwrap();
            assert_eq!(
                epochs(),
                if linked {
                    (before.0, before.1 + 1)
                } else {
                    (before.0 + 1, before.1)
                }
            );
            input(&store, 1, source);
            let t = turn(&store, 1, source);
            let sid = store.get_session(source).unwrap().unwrap().id;
            store.conn.lock().unwrap().execute("INSERT INTO question_sets_v2(token,chat_id,topic_id,owner_id,local_turn,session_id,binding_epoch,request_id,request_json,revoked) VALUES('pending',100,0,100,?1,?2,1,'r','{}',0)",params![t,sid]).unwrap();
            store.conn.lock().unwrap().execute_batch("CREATE TRIGGER reject_revoke BEFORE UPDATE OF revoked ON question_sets_v2 BEGIN SELECT RAISE(ABORT,'synthetic revoke failure'); END;").unwrap();
            let before_failure = epochs();
            assert!(store.revoke_question_sets(source).is_err());
            assert_eq!(epochs(), before_failure);
            assert_eq!(
                store
                    .conn
                    .lock()
                    .unwrap()
                    .query_row(
                        "SELECT revoked FROM question_sets_v2 WHERE token='pending'",
                        [],
                        |r| r.get::<_, i64>(0)
                    )
                    .unwrap(),
                0
            );
        }
    }
}
