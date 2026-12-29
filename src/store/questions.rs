//! Durable identities for the opt-in question protocol. No RPC channel is restored.
use super::*;
use crate::user_input::{NativeRequestId, UserInputRequest};

#[derive(Debug, Clone)]
pub struct QuestionSet {
    pub token: String,
    pub key: SessionKey,
    pub owner: i64,
    pub local_turn: i64,
    pub request_id: NativeRequestId,
    pub request: UserInputRequest,
    pub revoked: bool,
    pub items: Vec<QuestionItem>,
}

#[derive(Debug, Clone)]
pub struct QuestionItem {
    pub id: String,
    pub index: usize,
    pub message_id: Option<i64>,
    pub delivery: String,
    pub answer: Option<String>,
    pub revision: u32,
}

impl Store {
    pub(super) fn init_question_schema(&self) -> Result<()> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        add_column_if_missing(
            &conn,
            "sessions",
            "question_epoch",
            "INTEGER NOT NULL DEFAULT 0",
        )?;
        conn.execute_batch("CREATE TABLE IF NOT EXISTS question_sets_v2(
            token TEXT PRIMARY KEY, chat_id INTEGER NOT NULL, topic_id INTEGER NOT NULL,
            owner_id INTEGER NOT NULL, local_turn INTEGER NOT NULL REFERENCES turns(id) ON DELETE CASCADE,
            session_id INTEGER NOT NULL REFERENCES sessions(id) ON DELETE CASCADE, binding_epoch INTEGER NOT NULL,
            request_id TEXT NOT NULL, request_json TEXT NOT NULL, revoked INTEGER NOT NULL DEFAULT 0,
            UNIQUE(local_turn,request_id));
            CREATE TABLE IF NOT EXISTS question_items_v2(
            token TEXT NOT NULL REFERENCES question_sets_v2(token) ON DELETE CASCADE, question_id TEXT NOT NULL,
            question_index INTEGER NOT NULL, message_id INTEGER, delivery TEXT NOT NULL DEFAULT 'prepared',
            answer TEXT, revision INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY(token,question_id), UNIQUE(token,question_index));
            CREATE TABLE IF NOT EXISTS question_answer_receipts_v2(
            update_id INTEGER PRIMARY KEY REFERENCES incoming_updates(update_id) ON DELETE CASCADE,
            token TEXT NOT NULL, question_id TEXT NOT NULL, value TEXT NOT NULL,
            revision INTEGER NOT NULL, receipt_key TEXT NOT NULL, UNIQUE(token,receipt_key), FOREIGN KEY(token,question_id) REFERENCES question_items_v2(token,question_id) ON DELETE CASCADE);")?;
        Ok(())
    }

    pub fn create_question_set(&self, set: &QuestionSet) -> Result<()> {
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let (session, epoch, thread): (i64, i64, Option<String>) = tx.query_row(
            "SELECT s.id,s.question_epoch,s.codex_thread_id FROM sessions s JOIN turns t ON t.session_id=s.id WHERE s.chat_id=?1 AND s.thread_id=?2 AND t.id=?3 AND t.from_user_id=?4 AND t.status='running'",
            params![set.key.chat_id,set.key.thread_id,set.local_turn,set.owner], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
        if thread.as_deref() != Some(&set.request.thread_id) {
            return Err(anyhow!("question binding is not current"));
        }
        tx.execute("INSERT INTO question_sets_v2(token,chat_id,topic_id,owner_id,local_turn,session_id,binding_epoch,request_id,request_json,manual_generation)
            VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,(SELECT manual_generation FROM sessions WHERE id=?6))",params![set.token,set.key.chat_id,set.key.thread_id,set.owner,set.local_turn,
                session,epoch,serde_json::to_string(&set.request_id)?,serde_json::to_string(&set.request)?])?;
        for (index, q) in set.request.questions.iter().enumerate() {
            tx.execute(
                "INSERT INTO question_items_v2(token,question_id,question_index) VALUES(?1,?2,?3)",
                params![set.token, q.id, index as i64],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn question_set(&self, token: &str) -> Result<Option<QuestionSet>> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        let value = conn.query_row("SELECT chat_id,topic_id,owner_id,local_turn,request_id,request_json,revoked FROM question_sets_v2 WHERE token=?1",
            [token], |r| Ok((r.get::<_,i64>(0)?,r.get::<_,i64>(1)?,r.get::<_,i64>(2)?,r.get::<_,i64>(3)?,r.get::<_,String>(4)?,r.get::<_,String>(5)?,r.get::<_,bool>(6)?))).optional()?;
        let Some((chat, topic, owner, local_turn, request_id, request, revoked)) = value else {
            return Ok(None);
        };
        let mut statement=conn.prepare("SELECT question_id,question_index,message_id,delivery,answer,revision FROM question_items_v2 WHERE token=?1 ORDER BY question_index")?;
        let items = statement
            .query_map([token], |r| {
                Ok(QuestionItem {
                    id: r.get(0)?,
                    index: r.get::<_, i64>(1)? as usize,
                    message_id: r.get(2)?,
                    delivery: r.get(3)?,
                    answer: r.get(4)?,
                    revision: r.get(5)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(Some(QuestionSet {
            token: token.to_string(),
            key: SessionKey::new(chat, Some(topic)),
            owner,
            local_turn,
            request_id: serde_json::from_str(&request_id)?,
            request: serde_json::from_str(&request)?,
            revoked,
            items,
        }))
    }

    pub fn known_question_receipt(&self, chat: i64, message: i64) -> Result<bool> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        Ok(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM question_messages WHERE chat_id=?1 AND message_id=?2)",
            params![chat, message],
            |r| r.get(0),
        )?)
    }

    pub fn question_for_message(
        &self,
        key: SessionKey,
        message: i64,
    ) -> Result<Option<(String, usize)>> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        Ok(conn.query_row("SELECT s.token,i.question_index FROM question_items_v2 i JOIN question_sets_v2 s USING(token)
            WHERE s.chat_id=?1 AND s.topic_id=?2 AND i.message_id=?3 AND i.delivery='received'",
            params![key.chat_id,key.thread_id,message],|r| Ok((r.get(0)?,r.get::<_,i64>(1)? as usize))).optional()?)
    }

    /// Claim before send; an unknown outcome is never automatically sent again.
    pub fn claim_question_display(&self, token: &str, index: usize) -> Result<bool> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        Ok(conn.execute("UPDATE question_items_v2 SET delivery='sending' WHERE token=?1 AND question_index=?2 AND delivery='prepared'",
            params![token,index as i64])? == 1)
    }

    pub fn question_display_receipt(
        &self,
        set: &QuestionSet,
        index: usize,
        message: Option<i64>,
    ) -> Result<()> {
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let changed=tx.execute("UPDATE question_items_v2 SET delivery=?3,message_id=?4 WHERE token=?1 AND question_index=?2 AND delivery='sending'",
            params![set.token,index as i64,if message.is_some(){"received"}else{"unknown"},message])?;
        if changed != 1 {
            return Err(anyhow!("question display receipt is not available"));
        }
        if let Some(message) = message {
            tx.execute("INSERT INTO question_messages(chat_id,thread_id,message_id,turn_id,correlation_json) VALUES(?1,?2,?3,?4,?5)",
                params![set.key.chat_id,set.key.thread_id,message,set.local_turn,serde_json::json!({"schema":2,"requestKey":set.token,"questionId":set.items[index].id}).to_string()])?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Save the answer and its ingress receipt in one transaction before native I/O.
    pub fn admit_question_v2_answer(
        &self,
        set: &QuestionSet,
        index: usize,
        update: i64,
        value: &str,
        live: bool,
    ) -> Result<bool> {
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let prior: Option<String> = tx.query_row(
            "SELECT answer FROM question_items_v2 WHERE token=?1 AND question_index=?2",
            params![set.token, index as i64],
            |r| r.get(0),
        )?;
        if prior.as_deref() == Some(value) {
            return Ok(false);
        }
        let available:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM incoming_updates WHERE update_id=?1 AND status='processing' AND instance_id=?2)",params![update,self.instance_id],|r|r.get(0))?;
        if !available {
            return Err(anyhow!("question answer ingress is not available"));
        }
        let payload: String = tx.query_row(
            "SELECT payload_json FROM incoming_updates WHERE update_id=?1",
            [update],
            |r| r.get(0),
        )?;
        let payload: serde_json::Value = serde_json::from_str(&payload)?;
        let receipt_key = if let Some(id) = payload
            .pointer("/callback_query/id")
            .and_then(|v| v.as_str())
        {
            format!("callback:{id}")
        } else {
            format!(
                "message:{}",
                payload
                    .pointer("/message/message_id")
                    .and_then(|v| v.as_i64())
                    .context("answer message receipt missing")?
            )
        };
        let duplicate:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM question_answer_receipts_v2 WHERE token=?1 AND receipt_key=?2)",params![set.token,receipt_key],|r|r.get(0))?;
        if duplicate {
            return Ok(false);
        }
        let revoked: bool = tx.query_row(
            "SELECT revoked FROM question_sets_v2 WHERE token=?1",
            [&set.token],
            |r| r.get(0),
        )?;
        if revoked {
            let session_id = tx.query_row(
                "SELECT session_id FROM question_sets_v2 WHERE token=?1",
                [&set.token],
                |r| r.get(0),
            )?;
            if Self::private_target_revoked(&tx, session_id)? {
                return Ok(false);
            }
            return Err(anyhow!("question set was revoked"));
        }
        tx.execute("UPDATE question_items_v2 SET answer=?3,revision=revision+1 WHERE token=?1 AND question_index=?2",params![set.token,index as i64,value])?;
        tx.execute("INSERT INTO question_answer_receipts_v2(update_id,token,question_id,value,revision,receipt_key)
            SELECT ?1,token,question_id,?4,revision,?5 FROM question_items_v2 WHERE token=?2 AND question_index=?3",params![update,set.token,index as i64,value,receipt_key])?;
        if live {
            tx.execute("UPDATE incoming_updates SET status='question_saved',turn_id=?2,updated_at=?3 WHERE update_id=?1",params![update,set.local_turn,now_string()])?;
            tx.execute(
                "INSERT INTO question_answers(update_id,turn_id,request_id) VALUES(?1,?2,?3)",
                params![
                    update,
                    set.local_turn,
                    serde_json::to_string(&set.request_id)?
                ],
            )?;
        }
        tx.commit()?;
        Ok(true)
    }

    /// Full native maps are submitted once; partial answers remain known local facts.
    pub fn submit_question_v2_answers(&self, set: &QuestionSet) -> Result<()> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        conn.execute("UPDATE incoming_updates SET status='answering',updated_at=?3 WHERE status='question_saved' AND instance_id=?4 AND update_id IN
            (SELECT update_id FROM question_answer_receipts_v2 WHERE token=?1) AND turn_id=?2",
            params![set.token,set.local_turn,now_string(),self.instance_id])?;
        Ok(())
    }

    pub fn saved_question_answers(&self, set: &QuestionSet) -> Result<Vec<QuestionItem>> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        let mut query=conn.prepare("SELECT DISTINCT i.question_id,i.question_index,i.message_id,i.delivery,i.answer,i.revision
            FROM question_items_v2 i JOIN question_answer_receipts_v2 a ON a.token=i.token AND a.question_id=i.question_id
            JOIN incoming_updates u USING(update_id) WHERE i.token=?1 AND u.status='question_saved' ORDER BY i.question_index")?;
        Ok(query
            .query_map([&set.token], |r| {
                Ok(QuestionItem {
                    id: r.get(0)?,
                    index: r.get::<_, i64>(1)? as usize,
                    message_id: r.get(2)?,
                    delivery: r.get(3)?,
                    answer: r.get(4)?,
                    revision: r.get(5)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?)
    }

    /// Local partials inherit the one explicit late dispatch's confirmed/unknown outcome.
    pub fn link_saved_question_answers(&self, update: i64) -> Result<()> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        conn.execute("UPDATE incoming_updates SET status=(SELECT status FROM incoming_updates WHERE update_id=?1),
            turn_id=(SELECT turn_id FROM incoming_updates WHERE update_id=?1),updated_at=?2
            WHERE status='question_saved' AND update_id IN (SELECT a.update_id FROM question_answer_receipts_v2 a
            JOIN question_answer_receipts_v2 current ON current.token=a.token WHERE current.update_id=?1)
            AND (SELECT status FROM incoming_updates WHERE update_id=?1) IN ('started','settled','undetermined')",params![update,now_string()])?;
        Ok(())
    }

    pub fn revoke_question_sets(&self, key: SessionKey) -> Result<()> {
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let linked:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM shared_dialog_links l JOIN sessions s ON s.id IN(l.source_session_id,l.target_session_id) WHERE s.chat_id=?1 AND s.thread_id=?2)",params![key.chat_id,key.thread_id],|r|r.get(0))?;
        // A linked stop retires question controls, not the immutable thread binding.
        let sql = if linked {
            "UPDATE sessions SET question_epoch=question_epoch+1 WHERE chat_id=?1 AND thread_id=?2"
        } else {
            "UPDATE sessions SET manual_generation=manual_generation+1 WHERE chat_id=?1 AND thread_id=?2"
        };
        tx.execute(sql, params![key.chat_id, key.thread_id])?;
        tx.execute(
            "UPDATE question_sets_v2 SET revoked=1 WHERE chat_id=?1 AND topic_id=?2",
            params![key.chat_id, key.thread_id],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn question_sets_for_owner(&self, key: SessionKey, owner: i64) -> Result<Vec<QuestionSet>> {
        let tokens = {
            let conn = self.conn.lock().expect("store mutex poisoned");
            let mut query=conn.prepare("SELECT token FROM question_sets_v2 WHERE chat_id=?1 AND topic_id=?2 AND owner_id=?3 ORDER BY local_turn DESC LIMIT 10")?;
            query
                .query_map(params![key.chat_id, key.thread_id, owner], |r| {
                    r.get::<_, String>(0)
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?
        };
        tokens
            .iter()
            .map(|t| self.question_set(t)?.context("question set missing"))
            .collect()
    }

    pub fn question_scope_current(&self, set: &QuestionSet) -> Result<bool> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        let current:bool=conn.query_row("SELECT EXISTS(SELECT 1 FROM question_sets_v2 q JOIN sessions s ON s.id=q.session_id
            WHERE q.token=?1 AND q.revoked=0 AND q.manual_generation=s.manual_generation AND s.question_epoch=q.binding_epoch AND s.codex_thread_id=?2 AND s.force_fresh_thread=0)",
            params![set.token,set.request.thread_id],|r|r.get(0))?;
        drop(conn);
        Ok(current)
    }

    pub fn question_late_state(&self, set: &QuestionSet) -> Result<(bool, bool)> {
        self.question_late_state_with_retention(set, false)
    }

    pub fn question_late_state_with_retention(
        &self,
        set: &QuestionSet,
        enabled: bool,
    ) -> Result<(bool, bool)> {
        let scope =
            self.question_scope_current(set)? || (enabled && self.retention_scope_current(set)?);
        let conn = self.conn.lock().expect("store mutex poisoned");
        let current:bool=conn.query_row("SELECT EXISTS(SELECT 1 FROM question_sets_v2 q JOIN sessions s ON s.id=q.session_id JOIN turns t ON t.id=q.local_turn
            WHERE q.token=?1 AND q.revoked=0 AND s.force_fresh_thread=0 AND t.status='completed')",
            params![set.token],|r|r.get(0))?;
        if !current || !scope {
            return Ok((false, false));
        }
        let unknown:bool=conn.query_row("SELECT EXISTS(SELECT 1 FROM incoming_updates u JOIN turns t ON t.id=u.turn_id
            JOIN question_sets_v2 q ON q.session_id=t.session_id WHERE q.token=?1 AND u.status='undetermined')",[&set.token],|r|r.get(0))?;
        let own_unknown:bool=conn.query_row("SELECT EXISTS(SELECT 1 FROM question_answer_receipts_v2 a JOIN incoming_updates u USING(update_id) WHERE a.token=?1 AND u.status='undetermined')",[&set.token],|r|r.get(0))?;
        let latest:String=conn.query_row("SELECT t.status FROM turns t JOIN question_sets_v2 q ON q.session_id=t.session_id WHERE q.token=?1 ORDER BY t.id DESC LIMIT 1",[&set.token],|r|r.get(0))?;
        let queued:bool=conn.query_row("SELECT EXISTS(SELECT 1 FROM question_answer_receipts_v2 a JOIN incoming_updates u USING(update_id)
            JOIN question_sets_v2 q ON q.token=a.token WHERE q.chat_id=?1 AND q.topic_id=?2 AND u.status IN ('queued','steering'))",params![set.key.chat_id,set.key.thread_id],|r|r.get(0))?;
        Ok((
            !unknown && !own_unknown && matches!(latest.as_str(), "running" | "completed"),
            queued || latest == "running",
        ))
    }
}
