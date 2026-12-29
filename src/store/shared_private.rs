//! Private membership and receipts share the existing durable writer lane.
use super::*;
use crate::shared_private::{Control, Input, Kind, Output, Receipt, Status};
use crate::telegram;
use serde_json::{Value, json};

impl Store {
    pub(super) fn init_shared_private_schema(&self) -> Result<()> {
        self.conn.lock().unwrap().execute_batch(
            "CREATE TABLE IF NOT EXISTS shared_private_links (
                link_id TEXT PRIMARY KEY REFERENCES shared_dialog_links(link_id),
                revoked INTEGER NOT NULL DEFAULT 0 CHECK(revoked IN (0,1))
            );
            CREATE TABLE IF NOT EXISTS shared_private_requests (
                nonce TEXT PRIMARY KEY, link_id TEXT NOT NULL, kind TEXT NOT NULL, request TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS shared_private_request_link ON shared_private_requests(link_id,kind);",
        )?;
        Ok(())
    }

    pub fn private_shared_scope(&self, key: SessionKey) -> Result<bool> {
        Ok(self.conn.lock().unwrap().query_row(
            "SELECT EXISTS(SELECT 1 FROM shared_private_links p JOIN shared_dialog_links l USING(link_id)
             WHERE l.source_scope=?1 OR l.target_scope=?1)",
            [format!("{}:{}", key.chat_id, key.thread_id)], |r| r.get(0))?)
    }

    pub fn private_link_owner(&self, key: SessionKey) -> Result<i64> {
        Ok(self.conn.lock().unwrap().query_row(
            "SELECT l.owner_id FROM shared_private_links p JOIN shared_dialog_links l USING(link_id)
             WHERE l.source_scope=?1 OR l.target_scope=?1",
            [format!("{}:{}", key.chat_id, key.thread_id)], |r| r.get(0))?)
    }

    pub fn private_source_key(&self, link_id: &str, member: i64) -> Result<SessionKey> {
        Ok(self.conn.lock().unwrap().query_row(
            "SELECT s.chat_id,s.thread_id FROM shared_private_links p JOIN shared_dialog_links l USING(link_id)
             JOIN sessions s ON s.id=l.source_session_id WHERE p.link_id=?1 AND ?2 IN(l.source_session_id,l.target_session_id)",
            params![link_id, member],
            |r| Ok(SessionKey { chat_id: r.get(0)?, thread_id: r.get(1)? }),
        )?)
    }

    pub fn turn_was_private_shared(&self, turn_id: i64) -> Result<bool> {
        Ok(self.conn.lock().unwrap().query_row(
            "SELECT EXISTS(SELECT 1 FROM incoming_updates u JOIN shared_dialog_claims c USING(update_id)
             JOIN shared_private_links p USING(link_id) WHERE u.turn_id=?1)",
            [turn_id], |r| r.get(0))?)
    }

    pub(super) fn private_link(tx: &Connection, link: &str) -> Result<Option<Receipt>> {
        let row: Option<(String, bool)> = tx.query_row(
            "SELECT l.receipt,p.revoked FROM shared_private_links p JOIN shared_dialog_links l USING(link_id) WHERE link_id=?1",
            [link], |r| Ok((r.get(0)?, r.get(1)?)),
        ).optional()?;
        row.map(|(body, revoked)| {
            let mut receipt: Receipt = serde_json::from_str(&body)?;
            if revoked {
                receipt.status = Status::Revoked;
            }
            Ok(receipt)
        })
        .transpose()
    }

    pub fn shared_private_control(&self, control: &Control, update_id: i64) -> Result<Value> {
        let scopes = control.validate()?;
        let mut identity = serde_json::to_value(control)?;
        identity.as_object_mut().unwrap().remove("requestNonce");
        let identity = serde_json::to_string(&identity)?;
        let kind = serde_json::to_value(control.kind)?;
        let kind = kind.as_str().context("missing private control kind")?;
        let mut conn = self.conn.lock().unwrap();
        let admitted: Option<String> = conn.query_row(
            "SELECT payload_json FROM incoming_updates WHERE update_id=?1 AND instance_id=?2 AND status='processing'",
            params![update_id, self.instance_id], |r| r.get(0),
        ).optional()?;
        let admitted: telegram::Update =
            serde_json::from_str(&admitted.context("private control needs durable ingress")?)?;
        anyhow::ensure!(
            admitted.brazikai_shared_private_control.as_ref() == Some(control),
            "private control changed after journal"
        );
        conn.execute(
            "INSERT INTO shared_private_requests VALUES(?1,?2,?3,?4) ON CONFLICT(nonce) DO NOTHING",
            params![control.request_nonce, control.link_id, kind, identity],
        )?;
        let stored: String = conn.query_row(
            "SELECT request FROM shared_private_requests WHERE nonce=?1",
            [&control.request_nonce],
            |r| r.get(0),
        )?;
        anyhow::ensure!(stored == identity, "private request nonce reused");

        let tx = conn.transaction()?;
        let receipt = Self::private_link(&tx, &control.link_id)?;
        if let Some(receipt) = &receipt {
            anyhow::ensure!(
                receipt.owner_id == control.owner_id
                    && receipt.worker_id == control.worker_id
                    && receipt.account_id == control.account_id,
                "private link authority differs"
            );
        }
        let result = match (control.kind, receipt) {
            (Kind::Status, None) | (Kind::Revoke, None) => {
                json!({"linkId":control.link_id,"status":"absent"})
            }
            (Kind::Status, Some(receipt)) => serde_json::to_value(receipt)?,
            (Kind::Revoke, Some(mut receipt)) => {
                tx.execute(
                    "UPDATE shared_private_links SET revoked=1 WHERE link_id=?1",
                    [&control.link_id],
                )?;
                receipt.status = Status::Revoked;
                serde_json::to_value(receipt)?
            }
            (Kind::Link, Some(receipt)) => {
                let request: String = tx.query_row(
                    "SELECT request FROM shared_dialog_links WHERE link_id=?1",
                    [&control.link_id],
                    |r| r.get(0),
                )?;
                anyhow::ensure!(request == identity, "private link identity changed");
                serde_json::to_value(receipt)?
            }
            (Kind::Link, None) => {
                let revoked: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM shared_private_requests WHERE link_id=?1 AND kind='revoke')",
                    [&control.link_id], |r| r.get(0),
                )?;
                anyhow::ensure!(!revoked, "private link was retired");
                let (source, target) = scopes.context("private link needs scopes")?;
                Self::create_private_link(&tx, control, &identity, update_id, source, target)?
            }
        };
        tx.commit()?;
        Ok(result)
    }

    fn create_private_link(
        tx: &Connection,
        c: &Control,
        identity: &str,
        update: i64,
        source: SessionKey,
        target: SessionKey,
    ) -> Result<Value> {
        let (sid, generation, thread, cwd): (i64, i64, String, String) = tx.query_row(
            "SELECT id,manual_generation,codex_thread_id,cwd FROM sessions
             WHERE chat_id=?1 AND thread_id=?2 AND creator_user_id=?3 AND busy=0 AND force_fresh_thread=0",
            params![source.chat_id, source.thread_id, c.owner_id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )?;
        anyhow::ensure!(
            Some(sid) == c.expected_session_id
                && Some(generation) == c.expected_binding_epoch
                && Some(thread.as_str()) == c.expected_thread_id.as_deref(),
            "private source binding differs"
        );
        let conflict: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM sessions WHERE (chat_id=?1 AND thread_id=?2) OR (codex_thread_id=?3 AND id!=?4))
             OR EXISTS(SELECT 1 FROM shared_dialog_links WHERE ?4 IN(source_session_id,target_session_id))
             OR EXISTS(SELECT 1 FROM turns WHERE session_id=?4 AND status='running')
             OR EXISTS(SELECT 1 FROM question_sets_v2 q JOIN question_items_v2 i ON i.token=q.token WHERE q.session_id=?4 AND q.revoked=0 AND i.answer IS NULL)
             OR EXISTS(SELECT 1 FROM owner_stop_intents WHERE session_id=?4 AND (provider_turn IS NULL OR quiesced_at IS NULL))
             OR EXISTS(SELECT 1 FROM group_closed_scopes WHERE (chat_id=?1 AND thread_id=?2) OR (chat_id=?5 AND thread_id=?6))",
            params![target.chat_id,target.thread_id,thread,sid,source.chat_id,source.thread_id], |r| r.get(0),
        )?;
        anyhow::ensure!(!conflict, "private endpoint or native thread is occupied");
        Self::group_scope_uncertainty(tx, source, update)?;
        Self::group_scope_uncertainty(tx, target, update)?;
        let source_settings = Self::settings_for_session(tx, sid)?;
        // Give the second address its own local history and the source execution profile.
        tx.execute(
            "INSERT INTO sessions(chat_id,thread_id,codex_thread_id,cwd,model,reasoning_effort,service_tier,collaboration_mode,
              session_prompt,sandbox_mode,approval_policy,search_mode,add_dirs_json,creator_user_id,created_at,updated_at,manual_generation)
             SELECT ?2,?3,codex_thread_id,cwd,model,reasoning_effort,service_tier,collaboration_mode,
              session_prompt,sandbox_mode,approval_policy,search_mode,add_dirs_json,?2,?4,?4,1 FROM sessions WHERE id=?1",
            params![sid, target.chat_id, target.thread_id, now_string()],
        )?;
        let tid = tx.last_insert_rowid();
        let receipt = Receipt {
            status: Status::Linked,
            link_id: c.link_id.clone(),
            worker_id: c.worker_id.clone(),
            account_id: c.account_id.clone(),
            owner_id: c.owner_id,
            source_scope: c
                .source_scope
                .clone()
                .context("missing private source scope")?,
            target_scope: c
                .target_scope
                .clone()
                .context("missing private target scope")?,
            target_actor_id: target.chat_id,
            source_session_id: sid,
            target_session_id: tid,
            source_binding_epoch: generation,
            target_binding_epoch: 1,
            thread_id: thread,
        };
        tx.execute(
            "INSERT INTO shared_dialog_links(link_id,request,receipt,source_scope,target_scope,source_session_id,target_session_id,owner_id,thread_id,cwd)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
            params![c.link_id,identity,serde_json::to_string(&receipt)?,receipt.source_scope,receipt.target_scope,sid,tid,c.owner_id,receipt.thread_id,cwd],
        )?;
        tx.execute(
            "INSERT INTO shared_private_links(link_id) VALUES(?1)",
            [&c.link_id],
        )?;
        Self::share_settings(tx, sid, tid, &source_settings)?;
        Ok(serde_json::to_value(receipt)?)
    }

    pub(super) fn private_input_matches(receipt: &Receipt, input: &Input, session: i64) -> bool {
        let actor_binding = if session == receipt.source_session_id {
            (
                receipt.owner_id,
                &receipt.source_scope,
                receipt.source_binding_epoch,
            )
        } else if session == receipt.target_session_id {
            (
                receipt.target_actor_id,
                &receipt.target_scope,
                receipt.target_binding_epoch,
            )
        } else {
            return false;
        };
        (receipt.status == Status::Linked || session == receipt.source_session_id)
            && input.link_id == receipt.link_id
            && input.worker_id == receipt.worker_id
            && input.account_id == receipt.account_id
            && input.thread_id == receipt.thread_id
            && input.session_id == session
            && (input.actor_id, &input.scope, input.binding_epoch) == actor_binding
    }

    /// Only a previously claimed virtual update can originate a native turn's output proof.
    pub fn private_turn_output(
        &self,
        update: Option<i64>,
        key: SessionKey,
        actor: i64,
    ) -> Result<Option<Output>> {
        let conn = self.conn.lock().unwrap();
        let row: Option<(String, i64, Option<String>)> = conn.query_row(
            "SELECT p.link_id,s.id,(SELECT u.payload_json FROM shared_dialog_claims c JOIN incoming_updates u USING(update_id)
              WHERE c.link_id=p.link_id AND c.session_id=s.id AND c.update_id=?3 AND c.instance_id=?4 AND c.state='active' AND u.status='queued')
             FROM shared_private_links p JOIN shared_dialog_links l USING(link_id) JOIN sessions s ON s.id IN(l.source_session_id,l.target_session_id)
             WHERE s.chat_id=?1 AND s.thread_id=?2",
            params![key.chat_id, key.thread_id, update, self.instance_id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)),
        ).optional()?;
        let Some((link, session, payload)) = row else {
            return Ok(None);
        };
        let body: telegram::Update =
            serde_json::from_str(&payload.context("queued private claim missing")?)?;
        let input = body
            .brazikai_shared_private_input
            .context("private claim envelope missing")?;
        let receipt = Self::private_link(&conn, &link)?.context("private link disappeared")?;
        anyhow::ensure!(
            input.actor_id == actor && Self::private_input_matches(&receipt, &input, session),
            "private turn binding changed"
        );
        Ok(Some(Output {
            input,
            update_seq: body.update_id,
        }))
    }
}
