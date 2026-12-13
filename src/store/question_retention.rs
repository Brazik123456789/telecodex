//! Native-owned retention transitions. The broker supplies proofs, never SQL writes.
use super::questions::QuestionSet;
use super::*;
use crate::question_retention::{
    self as wire, AnswerProof, AnswerRequest, BindingProof, BindingRequest, Stage,
};
use anyhow::bail;

#[derive(Debug, Clone)]
pub struct RetentionSession {
    pub id: i64,
    pub thread: Option<String>,
    pub binding_epoch: i64,
    pub manual_generation: i64,
    pub force_fresh: bool,
}
#[derive(Debug, Clone)]
pub struct RetentionOrigin {
    pub session: RetentionSession,
    pub origin_binding_epoch: i64,
    pub manual_generation: i64,
    pub origin_sha256: String,
}
impl Store {
    pub(super) fn init_question_retention_schema(&self) -> Result<()> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        add_column_if_missing(
            &conn,
            "sessions",
            "manual_generation",
            "INTEGER NOT NULL DEFAULT 0",
        )?;
        add_column_if_missing(&conn, "question_sets_v2", "manual_generation", "INTEGER")?;
        // Only a still-current exact native binding can establish a legacy origin.

        conn.execute_batch("CREATE TABLE IF NOT EXISTS question_retention_edges(
            edge_id INTEGER PRIMARY KEY,transition_id TEXT NOT NULL UNIQUE,
            session_id INTEGER NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,owner_id INTEGER NOT NULL,
            chat_id INTEGER NOT NULL,topic_id INTEGER NOT NULL,manual_generation INTEGER NOT NULL,
            source_binding_epoch INTEGER NOT NULL,target_binding_epoch INTEGER NOT NULL,
            source_thread TEXT NOT NULL,target_thread TEXT NOT NULL,
            source_provider_epoch TEXT NOT NULL,target_provider_epoch TEXT NOT NULL,
            cutover_id INTEGER NOT NULL,checkpoint_sha256 TEXT NOT NULL,chain_sha256 TEXT NOT NULL,
            chain_json TEXT NOT NULL,proof_json TEXT NOT NULL,state TEXT NOT NULL,
            UNIQUE(session_id,target_binding_epoch));
            CREATE TABLE IF NOT EXISTS question_retention_answers(
            update_id INTEGER PRIMARY KEY REFERENCES incoming_updates(update_id) ON DELETE CASCADE,
            token TEXT NOT NULL REFERENCES question_sets_v2(token) ON DELETE CASCADE,question_id TEXT NOT NULL,
            grant_id TEXT NOT NULL,origin_sha256 TEXT NOT NULL,normalized_answer_sha256 TEXT NOT NULL,
            proof_json TEXT NOT NULL);")?;
        Ok(())
    }
    pub(super) fn backfill_question_retention_origin(&self) -> Result<()> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        conn.execute("UPDATE question_sets_v2 SET manual_generation=(SELECT manual_generation FROM sessions s WHERE s.id=question_sets_v2.session_id) WHERE manual_generation IS NULL AND revoked=0 AND EXISTS(SELECT 1 FROM sessions s WHERE s.id=question_sets_v2.session_id AND s.question_epoch=question_sets_v2.binding_epoch AND s.force_fresh_thread=0 AND s.codex_thread_id=json_extract(question_sets_v2.request_json,'$.threadId'))",[])?;
        Ok(())
    }
    pub fn retention_session(&self, key: SessionKey) -> Result<RetentionSession> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        Ok(conn.query_row("SELECT id,codex_thread_id,question_epoch,manual_generation,force_fresh_thread FROM sessions WHERE chat_id=?1 AND thread_id=?2",params![key.chat_id,key.thread_id],|r|Ok(RetentionSession{id:r.get(0)?,thread:r.get(1)?,binding_epoch:r.get(2)?,manual_generation:r.get(3)?,force_fresh:r.get(4)?}))?)
    }
    pub fn retention_origin(&self, set: &QuestionSet, index: usize) -> Result<RetentionOrigin> {
        let session = self.retention_session(set.key)?;
        let (epoch, generation): (i64, Option<i64>) = {
            let conn = self.conn.lock().expect("store mutex poisoned");
            conn.query_row("SELECT binding_epoch,manual_generation FROM question_sets_v2 WHERE token=?1 AND session_id=?2 AND revoked=0",params![set.token,session.id],|r|Ok((r.get(0)?,r.get(1)?)))?
        };
        let generation = generation.context("legacy question origin cannot be proved")?;
        if session.force_fresh || generation != session.manual_generation || set.revoked {
            bail!("question manual binding changed");
        }
        let item = set.items.get(index).context("question index unavailable")?;
        let origin = serde_json::json!({"request_key":set.token,"session_id":session.id,"owner_id":set.owner,"chat_id":set.key.chat_id,"topic_id":set.key.thread_id,"parent_local_turn_id":set.local_turn,"origin_binding_epoch":epoch,"manual_generation":generation,"origin_thread":set.request.thread_id,"native_request_id":set.request_id,"question_id":item.id,"question_index":index,"question_message_id":item.message_id.context("canonical question receipt unavailable")?,"request":set.request});
        Ok(RetentionOrigin {
            session,
            origin_binding_epoch: epoch,
            manual_generation: generation,
            origin_sha256: wire::value_hash(&origin),
        })
    }
    /// A broker cannot advance the native session; this single transaction owns CAS + edge.
    pub fn apply_retention_binding(
        &self,
        request: &BindingRequest,
        proof: &BindingProof,
    ) -> Result<i64> {
        proof.validate_prepare(request, &proof.issuer)?;
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let prior: Option<(i64, String)> = tx
            .query_row(
                "SELECT edge_id,proof_json FROM question_retention_edges WHERE transition_id=?1",
                [&proof.transition_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        if let Some((id, json)) = prior {
            if json != serde_json::to_string(proof)? {
                bail!("retention transition payload changed");
            }
            return Ok(id);
        }
        let changed=tx.execute("UPDATE sessions SET codex_thread_id=?1,question_epoch=?2,updated_at=?3 WHERE id=?4 AND chat_id=?5 AND thread_id=?6 AND codex_thread_id=?7 AND question_epoch=?8 AND manual_generation=?9 AND force_fresh_thread=0",params![proof.target_thread,proof.target_binding_epoch,now_string(),request.session_id,request.chat_id,request.topic_id,request.source_thread,request.source_binding_epoch,request.manual_generation])?;
        if changed != 1 {
            bail!("retention native binding changed before CAS");
        }
        let last = proof.chain.last().context("empty binding chain")?;
        tx.execute("INSERT INTO question_retention_edges(transition_id,session_id,owner_id,chat_id,topic_id,manual_generation,source_binding_epoch,target_binding_epoch,source_thread,target_thread,source_provider_epoch,target_provider_epoch,cutover_id,checkpoint_sha256,chain_sha256,chain_json,proof_json,state) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,'applied')",params![proof.transition_id,proof.session_id,proof.owner_id,proof.chat_id,proof.topic_id,proof.manual_generation,proof.source_binding_epoch,proof.target_binding_epoch,proof.source_thread,proof.target_thread,proof.source_provider_epoch,proof.target_provider_epoch,last.cutover_id,last.checkpoint_sha256,proof.chain_sha256,serde_json::to_string(&proof.chain)?,serde_json::to_string(proof)?])?;
        let id = tx.last_insert_rowid();
        tx.commit()?;
        Ok(id)
    }
    pub fn pending_retention_bindings(&self) -> Result<Vec<(i64, BindingProof)>> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        let mut query=conn.prepare("SELECT e.edge_id,e.proof_json FROM question_retention_edges e JOIN sessions s ON s.id=e.session_id WHERE e.state='applied' AND e.manual_generation=s.manual_generation AND e.target_binding_epoch=s.question_epoch AND e.target_thread=s.codex_thread_id AND s.force_fresh_thread=0 ORDER BY e.edge_id")?;
        let rows = query
            .query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows.into_iter()
            .map(|(edge, json)| Ok((edge, serde_json::from_str(&json)?)))
            .collect()
    }
    pub fn pending_retention_binding(
        &self,
        key: SessionKey,
    ) -> Result<Option<(i64, BindingProof)>> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        let row:Option<(i64,String)>=conn.query_row("SELECT e.edge_id,e.proof_json FROM question_retention_edges e JOIN sessions s ON s.id=e.session_id WHERE s.chat_id=?1 AND s.thread_id=?2 AND e.state='applied' AND e.manual_generation=s.manual_generation AND e.target_binding_epoch=s.question_epoch AND e.target_thread=s.codex_thread_id",params![key.chat_id,key.thread_id],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        row.map(|(id, json)| Ok((id, serde_json::from_str(&json)?)))
            .transpose()
    }
    pub fn confirm_retention_binding(&self, edge: i64, proof: &BindingProof) -> Result<()> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        let stored: String = conn.query_row(
            "SELECT proof_json FROM question_retention_edges WHERE edge_id=?1",
            [edge],
            |r| r.get(0),
        )?;
        proof.validate_confirm(&serde_json::from_str(&stored)?, edge)?;
        let changed=conn.execute("UPDATE question_retention_edges SET state='confirmed' WHERE edge_id=?1 AND transition_id=?2 AND EXISTS(SELECT 1 FROM sessions s WHERE s.id=question_retention_edges.session_id AND s.codex_thread_id=question_retention_edges.target_thread AND s.question_epoch=question_retention_edges.target_binding_epoch AND s.manual_generation=question_retention_edges.manual_generation AND s.force_fresh_thread=0)",params![edge,proof.transition_id])?;
        if changed != 1 {
            bail!("retention native confirmation no longer current");
        }
        Ok(())
    }
    /// Fold confirmed native edge segments against the issuer's full OWN chain.
    pub fn retention_chain_current(
        &self,
        origin: &RetentionOrigin,
        proof: &AnswerProof,
    ) -> Result<bool> {
        let mut epoch = origin.origin_binding_epoch;
        let mut thread = proof.origin_thread.clone();
        let mut offset = 0;
        let conn = self.conn.lock().expect("store mutex poisoned");
        let mut q=conn.prepare("SELECT source_binding_epoch,target_binding_epoch,source_thread,target_thread,chain_json FROM question_retention_edges WHERE session_id=?1 AND manual_generation=?2 AND source_binding_epoch>=?3 AND target_binding_epoch<=?4 AND state='confirmed' ORDER BY source_binding_epoch")?;
        let rows = q
            .query_map(
                params![
                    origin.session.id,
                    origin.manual_generation,
                    epoch,
                    origin.session.binding_epoch
                ],
                |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, String>(4)?,
                    ))
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for (from, to, old, new, json) in rows {
            let segment: Vec<wire::ChainEdge> = serde_json::from_str(&json)?;
            if from != epoch
                || to != epoch + 1
                || old != thread
                || segment.is_empty()
                || proof.chain.get(offset..offset + segment.len()) != Some(segment.as_slice())
            {
                return Ok(false);
            }
            offset += segment.len();
            epoch = to;
            thread = new;
        }
        // The unbound suffix is allowed ONLY at enqueue, never provider write.
        if epoch != origin.session.binding_epoch
            || Some(thread.as_str()) != origin.session.thread.as_deref()
        {
            return Ok(false);
        }
        Ok(
            if proof.stage == Stage::Enqueue && proof.target_thread != thread {
                offset < proof.chain.len() && proof.chain[offset].source_thread == thread
            } else {
                offset == proof.chain.len() && proof.target_thread == thread
            },
        )
    }
    pub fn save_retention_answer(
        &self,
        update: i64,
        set: &QuestionSet,
        proof: &AnswerProof,
    ) -> Result<()> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        let prior: Option<String> = conn
            .query_row(
                "SELECT proof_json FROM question_retention_answers WHERE update_id=?1",
                [update],
                |r| r.get(0),
            )
            .optional()?;
        let json = serde_json::to_string(proof)?;
        if prior.as_ref().is_some_and(|p| p != &json) {
            bail!("retention answer proof changed");
        }
        conn.execute("INSERT OR IGNORE INTO question_retention_answers(update_id,token,question_id,grant_id,origin_sha256,normalized_answer_sha256,proof_json) SELECT ?1,?2,?3,?4,?5,?6,?7 WHERE EXISTS(SELECT 1 FROM incoming_updates WHERE update_id=?1 AND instance_id=?8 AND status='processing')",params![update,set.token,proof.question_id,proof.grant_id,proof.origin_sha256,proof.normalized_answer_sha256,json,self.instance_id])?;
        Ok(())
    }
    pub fn retention_answer(&self, update: i64) -> Result<Option<AnswerProof>> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        let json: Option<String> = conn
            .query_row(
                "SELECT proof_json FROM question_retention_answers WHERE update_id=?1",
                [update],
                |r| r.get(0),
            )
            .optional()?;
        json.map(|j| Ok(serde_json::from_str(&j)?)).transpose()
    }
    pub fn incoming_question_payload(&self, update: i64) -> Result<serde_json::Value> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        let json: String = conn.query_row(
            "SELECT payload_json FROM incoming_updates WHERE update_id=?1",
            [update],
            |r| r.get(0),
        )?;
        Ok(serde_json::from_str(&json)?)
    }
    pub fn retention_answer_set_hash(&self, set: &QuestionSet) -> Result<String> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        let mut values = Vec::new();
        for item in &set.items {
            let mut q=conn.prepare("SELECT update_id,revision,receipt_key,value FROM question_answer_receipts_v2 WHERE token=?1 AND question_id=?2 ORDER BY revision,update_id")?;
            let receipts=q.query_map(params![set.token,item.id],|r|Ok(serde_json::json!({"update_id":r.get::<_,i64>(0)?,"revision":r.get::<_,i64>(1)?,"receipt_key":r.get::<_,String>(2)?,"value_sha256":wire::text_hash(&r.get::<_,String>(3)?)})))?.collect::<rusqlite::Result<Vec<_>>>()?;
            values.push(serde_json::json!({"question_id":item.id,"question_index":item.index,"revision":item.revision,"answers":item.answer.iter().collect::<Vec<_>>(),"source_receipts":receipts}));
        }
        Ok(wire::value_hash(&serde_json::Value::Array(values)))
    }
    pub fn retention_request(
        &self,
        set: &QuestionSet,
        index: usize,
        update: i64,
        value: &str,
        submission: wire::Submission,
    ) -> Result<(AnswerRequest, RetentionOrigin)> {
        let wire::Submission {
            stage,
            kind,
            dispatch,
        } = submission;
        let origin = self.retention_origin(set, index)?;
        let request = AnswerRequest {
            schema: 1,
            purpose: "answer".into(),
            stage,
            dispatch_kind: kind,
            request_key: set.token.clone(),
            question_id: set.items[index].id.clone(),
            original_message_id: set.items[index]
                .message_id
                .context("missing canonical message")?,
            original_answer_update_id: update,
            session_id: origin.session.id,
            owner_id: set.owner,
            chat_id: set.key.chat_id,
            topic_id: set.key.thread_id,
            origin_binding_epoch: origin.origin_binding_epoch,
            current_binding_epoch: origin.session.binding_epoch,
            manual_generation: origin.manual_generation,
            origin_thread: set.request.thread_id.clone(),
            current_thread: origin
                .session
                .thread
                .clone()
                .context("missing current thread")?,
            normalized_answer_sha256: wire::text_hash(value),
            answer_set_sha256: if stage == Stage::ProviderWrite {
                Some(self.retention_answer_set_hash(set)?)
            } else {
                None
            },
            dispatch,
        };
        Ok((request, origin))
    }
    pub fn retention_scope_current(&self, set: &QuestionSet) -> Result<bool> {
        let proofs = {
            let conn = self.conn.lock().expect("store mutex poisoned");
            let mut q=conn.prepare("SELECT proof_json FROM question_retention_answers WHERE token=?1 ORDER BY update_id DESC")?;
            q.query_map([&set.token], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?
        };
        for json in proofs {
            let proof: AnswerProof = serde_json::from_str(&json)?;
            let Some(index) = set.items.iter().position(|q| q.id == proof.question_id) else {
                continue;
            };
            let Ok(origin) = self.retention_origin(set, index) else {
                continue;
            };
            if self.retention_chain_current(&origin, &proof)? {
                return Ok(true);
            }
        }
        Ok(false)
    }
    pub fn retention_updates_for_request(
        &self,
        turn: i64,
        id: &crate::user_input::NativeRequestId,
    ) -> Result<Vec<i64>> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        let mut q=conn.prepare("SELECT a.update_id FROM question_retention_answers a JOIN question_sets_v2 q ON q.token=a.token JOIN question_answer_receipts_v2 r ON r.update_id=a.update_id JOIN question_items_v2 i ON i.token=r.token AND i.question_id=r.question_id AND i.revision=r.revision WHERE q.local_turn=?1 AND q.request_id=?2 ORDER BY a.update_id")?;
        Ok(
            q.query_map(params![turn, serde_json::to_string(id)?], |r| r.get(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?,
        )
    }

    pub fn question_set_for_answer(&self, update: i64) -> Result<Option<QuestionSet>> {
        let token: Option<String> = {
            let conn = self.conn.lock().expect("store mutex poisoned");
            conn.query_row(
                "SELECT token FROM question_answer_receipts_v2 WHERE update_id=?1",
                [update],
                |r| r.get(0),
            )
            .optional()?
        };
        token
            .map(|token| {
                self.question_set(&token)?
                    .context("question answer origin missing")
            })
            .transpose()
    }
    pub fn retention_answer_value(&self, update: i64) -> Result<Option<String>> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        Ok(conn
            .query_row(
                "SELECT value FROM question_answer_receipts_v2 WHERE update_id=?1",
                [update],
                |r| r.get(0),
            )
            .optional()?)
    }
    pub fn question_late_or_live_authorized(
        &self,
        set: &QuestionSet,
        turn: i64,
        live: bool,
    ) -> Result<bool> {
        if !live && !self.question_late_state_with_retention(set, true)?.0 {
            return Ok(false);
        }
        let origin = self.retention_origin(set, 0)?;
        let conn = self.conn.lock().expect("store mutex poisoned");
        let status: Option<(String, i64, i64)> = conn
            .query_row(
                "SELECT status,session_id,from_user_id FROM turns WHERE id=?1",
                [turn],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        let unknown:bool=conn.query_row("SELECT EXISTS(SELECT 1 FROM incoming_updates u JOIN turns t ON t.id=u.turn_id WHERE t.session_id=?1 AND u.status='undetermined')",[origin.session.id],|r|r.get(0))?;
        if unknown || status != Some(("running".into(), origin.session.id, set.owner)) {
            return Ok(false);
        }
        if live {
            return Ok(turn == set.local_turn);
        }
        let completed: bool = conn.query_row(
            "SELECT status='completed' FROM turns WHERE id=?1",
            [set.local_turn],
            |r| r.get(0),
        )?;
        Ok(completed)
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
            sandbox_mode: "workspace-write".into(),
            approval_policy: "on-request".into(),
            search_mode: crate::config::SearchMode::Disabled,
            add_dirs: vec![],
        }
    }
    #[test]
    fn automatic_binding_cas_preserves_manual_generation_and_confirms_exact_edge() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let key = SessionKey::new(100, Some(7));
        let store = Store::open(file.path(), &[100], &defaults()).unwrap();
        let session = store.ensure_session(key, 100, &defaults()).unwrap();
        store.set_session_codex_thread(key, "source").unwrap();
        let before = store.retention_session(key).unwrap();
        let request = BindingRequest {
            schema: 1,
            purpose: "prepare_binding".into(),
            session_id: session.id,
            owner_id: 100,
            chat_id: 100,
            topic_id: 7,
            source_thread: "source".into(),
            target_thread: "target".into(),
            source_binding_epoch: before.binding_epoch,
            manual_generation: before.manual_generation,
        };
        let chain = vec![wire::ChainEdge {
            cutover_id: 1,
            source_provider_epoch: "10000000-0000-4000-8000-000000000001".into(),
            target_provider_epoch: "10000000-0000-4000-8000-000000000002".into(),
            source_thread: "source".into(),
            target_thread: "target".into(),
            checkpoint_sha256: "a".repeat(64),
        }];
        let proof = BindingProof {
            schema: 1,
            purpose: "prepare_binding".into(),
            status: wire::Status::VerifiedTarget,
            issuer: wire::Issuer {
                installation: "fixture".into(),
                worker: "worker".into(),
                provider: "codex".into(),
            },
            transition_id: "owned-transition".into(),
            native_edge_id: None,
            session_id: session.id,
            owner_id: 100,
            chat_id: 100,
            topic_id: 7,
            manual_generation: before.manual_generation,
            source_binding_epoch: before.binding_epoch,
            target_binding_epoch: before.binding_epoch + 1,
            source_thread: "source".into(),
            target_thread: "target".into(),
            source_provider_epoch: chain[0].source_provider_epoch.clone(),
            target_provider_epoch: chain[0].target_provider_epoch.clone(),
            chain_sha256: wire::value_hash(&serde_json::to_value(&chain).unwrap()),
            chain,
        };
        proof.validate_prepare(&request, &proof.issuer).unwrap();
        let edge = store.apply_retention_binding(&request, &proof).unwrap();
        assert_eq!(
            store.apply_retention_binding(&request, &proof).unwrap(),
            edge
        );
        let current = store.retention_session(key).unwrap();
        assert_eq!(current.binding_epoch, before.binding_epoch + 1);
        assert_eq!(current.manual_generation, before.manual_generation);
        assert_eq!(current.thread.as_deref(), Some("target"));
        assert_eq!(
            store.pending_retention_binding(key).unwrap().unwrap().0,
            edge
        );
        let mut confirmed = proof.clone();
        confirmed.native_edge_id = Some(edge);
        confirmed.purpose = "confirm_binding".into();
        confirmed.status = wire::Status::NativeConfirmed;
        confirmed.validate_confirm(&proof, edge).unwrap();
        store.confirm_retention_binding(edge, &confirmed).unwrap();
        assert!(store.pending_retention_binding(key).unwrap().is_none());
        store.clear_session_conversation(key).unwrap();
        assert_eq!(
            store.retention_session(key).unwrap().manual_generation,
            before.manual_generation + 1
        );
        assert!(store.confirm_retention_binding(edge, &confirmed).is_err());
        drop(store);
        let store = Store::open(file.path(), &[100], &defaults()).unwrap();
        assert_eq!(
            store.retention_session(key).unwrap().manual_generation,
            before.manual_generation + 1
        );
        assert!(store.pending_retention_binding(key).unwrap().is_none());
    }
    #[test]
    fn explicit_same_thread_attach_invalidates_controls_but_observed_same_id_is_noop() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let key = SessionKey::new(100, Some(7));
        let store = Store::open(file.path(), &[100], &defaults()).unwrap();
        let session = store.ensure_session(key, 100, &defaults()).unwrap();
        store.set_session_codex_thread(key, "source").unwrap();
        let turn = store
            .record_turn_started(
                session.id,
                &TurnRequest {
                    session_key: key,
                    from_user_id: 100,
                    prompt: "synthetic question".into(),
                    runtime_instructions: None,
                    attachments: vec![],
                    review_mode: None,
                    override_search_mode: None,
                },
            )
            .unwrap();
        let set=QuestionSet{token:"manual-origin".into(),key,owner:100,local_turn:turn,request_id:crate::user_input::NativeRequestId::Number(17),revoked:false,items:vec![],request:serde_json::from_value(serde_json::json!({"threadId":"source","turnId":"native-turn","itemId":"item","isBlocking":true,"questions":[{"id":"one","header":"One","question":"Choose","options":null}]})).unwrap()};
        store.create_question_set(&set).unwrap();
        let set = store.question_set(&set.token).unwrap().unwrap();
        assert!(store.claim_question_display(&set.token, 0).unwrap());
        store.question_display_receipt(&set, 0, Some(500)).unwrap();
        let set = store.question_set(&set.token).unwrap().unwrap();
        assert!(store.question_scope_current(&set).unwrap());
        assert!(store.retention_origin(&set, 0).is_ok());
        let before = store.retention_session(key).unwrap();
        store.set_session_codex_thread(key, "source").unwrap();
        let observed = store.retention_session(key).unwrap();
        assert_eq!(observed.manual_generation, before.manual_generation);
        assert_eq!(observed.binding_epoch, before.binding_epoch);
        assert!(store.question_scope_current(&set).unwrap());
        store.attach_session_codex_thread(key, "source").unwrap();
        let attached = store.retention_session(key).unwrap();
        assert_eq!(attached.manual_generation, before.manual_generation + 1);
        assert_eq!(attached.binding_epoch, before.binding_epoch);
        assert_eq!(attached.thread.as_deref(), Some("source"));
        assert!(!store.question_scope_current(&set).unwrap());
        assert!(store.retention_origin(&set, 0).is_err());
    }
}
