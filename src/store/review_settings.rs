//! A positive no-dispatch fact for exactly one trusted sealed review input.
use super::*;
use crate::{dialog_control::digest, telegram::ReviewSettingsGuard};
use serde_json::{Value, json};

#[derive(Debug)]
pub struct RejectedBeforeStart;
impl std::fmt::Display for RejectedBeforeStart {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("sealed review settings changed before local turn start")
    }
}
impl std::error::Error for RejectedBeforeStart {}

impl Store {
    pub(super) fn validate_review_guard_binding(
        &self,
        conn: &Connection,
        guard: &ReviewSettingsGuard,
        update: i64,
        current: &Value,
    ) -> Result<()> {
        anyhow::ensure!(
            self.dialog_settings_enabled
                .load(std::sync::atomic::Ordering::SeqCst),
            "review settings guard disabled"
        );
        let allowed: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM users WHERE tg_user_id=?1 AND allowed=1 AND role='admin')",
            [guard.owner_id],
            |r| r.get(0),
        )?;
        anyhow::ensure!(allowed, "sealed review owner is unavailable");
        let payload: String = conn.query_row("SELECT payload_json FROM incoming_updates WHERE update_id=?1 AND instance_id=?2 AND status IN ('processing','queued') AND turn_id IS NULL", params![update,self.instance_id], |r|r.get(0))?;
        let input: crate::telegram::Update = serde_json::from_str(&payload)?;
        input.validate_broker_batch(true)?;
        input.validate_review_settings_guard(true, true)?;
        anyhow::ensure!(
            input
                .brazikai_batch
                .as_ref()
                .and_then(|b| b.review_settings_guard.as_ref())
                .map(serde_json::to_value)
                .transpose()?
                == Some(serde_json::to_value(guard)?),
            "review guard source differs"
        );
        anyhow::ensure!(
            current["ownerId"] == guard.owner_id
                && current["sessionId"] == guard.session_id
                && current["scope"] == guard.scope
                && current["threadId"] == guard.thread_id
                && current["bindingEpoch"] == guard.binding_epoch
                && current["settingsId"] == guard.settings_id,
            "review guard binding differs"
        );
        Ok(())
    }

    /// Validate before the first shared admission. A false result can enter the queue.
    pub fn review_settings_rejected(
        &self,
        guard: &ReviewSettingsGuard,
        update: i64,
    ) -> Result<bool> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let current = Self::settings_for_session(&tx, guard.session_id)?;
        self.validate_review_guard_binding(&tx, guard, update, &current)?;
        if current["digest"] == guard.expected_effective_digest {
            return Ok(false);
        }
        self.reject_review_before_start(&tx, guard, update, &current)?;
        tx.commit()?;
        Ok(true)
    }

    pub(super) fn reject_review_before_start(
        &self,
        tx: &rusqlite::Transaction<'_>,
        guard: &ReviewSettingsGuard,
        update: i64,
        current: &Value,
    ) -> Result<()> {
        let guard_digest = digest(&serde_json::to_value(guard)?);
        let receipt = json!({"version":1,"kind":"RejectedBeforeStart","updateId":update,"materialReceipt":guard.material_receipt,"guardDigest":guard_digest,"expectedEffectiveDigest":guard.expected_effective_digest,"observedEffectiveDigest":current["digest"],"ownerId":guard.owner_id,"sessionId":guard.session_id,"scope":guard.scope,"threadId":guard.thread_id,"bindingEpoch":guard.binding_epoch,"settingsId":guard.settings_id,"reason":"SETTINGS_CHANGED","localTurnId":null});
        // Never retire a foreign, unknown or already-dispatched claim.
        let claim: Option<(String, i64, String, String)> = tx.query_row("SELECT link_id,session_id,state,instance_id FROM shared_dialog_claims WHERE update_id=?1",[update],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
        if let Some((link, session, state, instance)) = claim {
            anyhow::ensure!(
                session == guard.session_id && state == "active" && instance == self.instance_id,
                "review claim is not owned and positively undispatched"
            );
            tx.execute("DELETE FROM shared_dialog_claims WHERE update_id=?1 AND session_id=?2 AND state='active' AND instance_id=?3",params![update,session,self.instance_id])?;
            tx.execute("UPDATE shared_dialog_links SET lane_state='idle',lane_session_id=NULL WHERE link_id=?1 AND lane_session_id=?2 AND lane_state='busy' AND NOT EXISTS(SELECT 1 FROM shared_dialog_claims c JOIN incoming_updates u USING(update_id) WHERE c.link_id=?1 AND (c.state!='settled' OR u.status='undetermined')) AND NOT EXISTS(SELECT 1 FROM question_sets_v2 q JOIN question_items_v2 i ON i.token=q.token WHERE q.session_id IN(source_session_id,target_session_id) AND q.revoked=0 AND i.answer IS NULL) AND NOT EXISTS(SELECT 1 FROM owner_stop_intents o WHERE o.session_id IN(source_session_id,target_session_id) AND (o.provider_turn IS NULL OR o.quiesced_at IS NULL))",params![link,session])?;
        }
        tx.execute("INSERT INTO review_settings_rejections VALUES(?1,?2,?3,?4,?5,?6,?7,'SETTINGS_CHANGED',?8)",params![update,guard.material_receipt,guard_digest,current["digest"].as_str(),guard.owner_id,guard.session_id,guard.scope,serde_json::to_string(&receipt)?])?;
        let changed = tx.execute("UPDATE incoming_updates SET status='handled',updated_at=?3 WHERE update_id=?1 AND instance_id=?2 AND status IN ('processing','queued') AND turn_id IS NULL",params![update,self.instance_id,now_string()])?;
        anyhow::ensure!(
            changed == 1,
            "review input is no longer positively undispatched"
        );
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
            search_mode: crate::config::SearchMode::Disabled,
            add_dirs: vec![],
        }
    }
    fn fixture() -> (tempfile::NamedTempFile, Store, SessionKey, SessionKey) {
        let file = tempfile::NamedTempFile::new().unwrap();
        let store = Store::open(file.path(), &[100], &defaults()).unwrap();
        let source = SessionKey::new(100, None);
        let target = SessionKey::new(-100, Some(7));
        let session = store.ensure_session(source, 100, &defaults()).unwrap();
        store
            .attach_session_codex_thread(source, "native-same")
            .unwrap();
        let from = store.group_session(source, 100).unwrap();
        let to = store.group_bind(target, 100, &defaults()).unwrap();
        let control = serde_json::from_value(json!({"version":1,"requestNonce":Uuid::now_v7(),"ownerId":100,"kind":"linkShared","params":{"linkId":Uuid::now_v7(),"sourceScope":"100:0","targetScope":"-100:7","expectedSessionId":session.id,"expectedBindingEpoch":from["bindingEpoch"],"expectedTargetSessionId":to["sessionId"],"expectedTargetBindingEpoch":to["bindingEpoch"],"expectedGroupEpoch":to["groupEpoch"],"expectedThreadId":"native-same","expectedCwd":defaults().cwd}})).unwrap();
        store.link_shared(&control, 0).unwrap();
        store.configure_dialog_settings(true).unwrap();
        (file, store, source, target)
    }
    fn guarded_input(
        store: &Store,
        key: SessionKey,
        id: i64,
    ) -> (ReviewSettingsGuard, crate::telegram::Update) {
        let settings = store.dialog_settings(key).unwrap();
        let guard: ReviewSettingsGuard = serde_json::from_value(json!({"version":1,"materialReceipt":Uuid::now_v7(),"ownerId":100,"scope":settings["scope"],"sessionId":settings["sessionId"],"threadId":settings["threadId"],"bindingEpoch":settings["bindingEpoch"],"settingsId":settings["settingsId"],"expectedEffectiveDigest":settings["digest"]})).unwrap();
        let message = json!({"message_id":id,"from":{"id":100,"is_bot":false,"first_name":"Owner"},"chat":{"id":key.chat_id,"type":"private"},"message_thread_id":key.thread_id,"text":format!("Материалы пользователя\n[BRAZIKAI_MATERIAL_V1:{}]",guard.material_receipt)});
        let update = serde_json::from_value(json!({"update_id":id,"message":message,"brazikai_batch":{"version":1,"batch_id":format!("human-review:{id}"),"messages":[message],"review_settings_guard":guard}})).unwrap();
        (guard, update)
    }
    fn admit(store: &Store, input: &crate::telegram::Update) {
        assert!(store.admit_update(input).unwrap());
        store.begin_update(input.update_id).unwrap();
    }
    fn request(key: SessionKey) -> TurnRequest {
        TurnRequest {
            session_key: key,
            from_user_id: 100,
            prompt: "sealed review".into(),
            runtime_instructions: None,
            attachments: vec![],
            review_mode: None,
            override_search_mode: None,
        }
    }
    fn count(store: &Store, table: &str) -> i64 {
        store
            .conn
            .lock()
            .unwrap()
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
            .unwrap()
    }
    #[test]
    fn review_settings_early_and_queued_drift_are_atomic_no_turn_and_release_only_own_claim() {
        for queued in [false, true] {
            let (_file, store, source, target) = fixture();
            let (guard, input) = guarded_input(&store, source, 1);
            admit(&store, &input);
            assert!(!store.review_settings_rejected(&guard, 1).unwrap());
            if queued {
                assert_eq!(
                    store.claim_shared_input(source, 100, 1).unwrap(),
                    "accepted"
                );
                store.mark_update_queued(1).unwrap();
            }
            store
                .set_session_reasoning_effort(target, Some("high"))
                .unwrap();
            if queued {
                let mut session = store.get_session(source).unwrap().unwrap();
                let error = store
                    .start_guarded_turn_with_settings(
                        &mut session,
                        &request(source),
                        None,
                        Some((&guard, 1)),
                    )
                    .unwrap_err();
                assert!(error.is::<RejectedBeforeStart>());
            } else {
                assert!(store.review_settings_rejected(&guard, 1).unwrap());
            }
            assert_eq!(count(&store, "turns"), 0);
            assert_eq!(count(&store, "turn_settings"), 0);
            assert_eq!(count(&store, "shared_dialog_claims"), 0);
            assert!(!store.get_session(source).unwrap().unwrap().busy);
            let conn = store.conn.lock().unwrap();
            assert_eq!(
                conn.query_row(
                    "SELECT status,turn_id FROM incoming_updates WHERE update_id=1",
                    [],
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<i64>>(1)?))
                )
                .unwrap(),
                ("handled".into(), None)
            );
            let raw: String = conn
                .query_row(
                    "SELECT receipt_json FROM review_settings_rejections WHERE update_id=1",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            let receipt: Value = serde_json::from_str(&raw).unwrap();
            assert_eq!(
                receipt["guardDigest"],
                digest(&serde_json::to_value(&guard).unwrap())
            );
            assert_eq!(receipt["reason"], "SETTINGS_CHANGED");
            assert_ne!(
                receipt["expectedEffectiveDigest"],
                receipt["observedEffectiveDigest"]
            );
            drop(conn);
            // A fresh input on the other address is admitted. No new UNKNOWN tail exists.
            let (_, next) = guarded_input(&store, target, 2);
            admit(&store, &next);
            assert_eq!(
                store.claim_shared_input(target, 100, 2).unwrap(),
                "accepted"
            );
        }
    }
    #[test]
    fn review_settings_matching_start_is_once_and_frozen_after_overlay_change() {
        let (_file, store, source, target) = fixture();
        let (guard, input) = guarded_input(&store, source, 1);
        admit(&store, &input);
        assert!(!store.review_settings_rejected(&guard, 1).unwrap());
        store.claim_shared_input(source, 100, 1).unwrap();
        store.mark_update_queued(1).unwrap();
        let mut session = store.get_session(source).unwrap().unwrap();
        let turn = store
            .start_guarded_turn_with_settings(
                &mut session,
                &request(source),
                None,
                Some((&guard, 1)),
            )
            .unwrap();
        store
            .set_session_reasoning_effort(target, Some("high"))
            .unwrap();
        assert!(
            store
                .start_guarded_turn_with_settings(
                    &mut session,
                    &request(source),
                    None,
                    Some((&guard, 1))
                )
                .is_err()
        );
        let conn = store.conn.lock().unwrap();
        let raw: String = conn
            .query_row(
                "SELECT snapshot_json FROM turn_settings WHERE turn_id=?1",
                [turn],
                |r| r.get(0),
            )
            .unwrap();
        let snapshot: Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(snapshot["digest"], guard.expected_effective_digest);
        assert!(snapshot["effort"].is_null());
        drop(conn);
        assert_eq!(count(&store, "turns"), 1);
        assert_eq!(count(&store, "review_settings_rejections"), 0);
    }
    #[test]
    fn review_settings_foreign_unknown_and_changed_identity_never_retired() {
        for change in ["foreign", "unknown", "binding", "source", "settingsId"] {
            let (_file, store, source, _target) = fixture();
            let (mut guard, input) = guarded_input(&store, source, 1);
            admit(&store, &input);
            store.claim_shared_input(source, 100, 1).unwrap();
            store.mark_update_queued(1).unwrap();
            store
                .set_session_reasoning_effort(source, Some("high"))
                .unwrap();
            {
                let conn = store.conn.lock().unwrap();
                match change {
                    "foreign" => {
                        conn.execute("UPDATE shared_dialog_claims SET instance_id='foreign' WHERE update_id=1",[]).unwrap();
                    }
                    "unknown" => {
                        conn.execute(
                            "UPDATE shared_dialog_claims SET state='unknown' WHERE update_id=1",
                            [],
                        )
                        .unwrap();
                    }
                    "binding" => guard.binding_epoch += 1,
                    "source" => guard.material_receipt = Uuid::now_v7().to_string(),
                    _ => guard.settings_id = "b".repeat(64),
                }
            }
            let mut session = store.get_session(source).unwrap().unwrap();
            let error = store
                .start_guarded_turn_with_settings(
                    &mut session,
                    &request(source),
                    None,
                    Some((&guard, 1)),
                )
                .unwrap_err();
            assert!(!error.is::<RejectedBeforeStart>());
            assert_eq!(count(&store, "review_settings_rejections"), 0);
            assert_eq!(count(&store, "shared_dialog_claims"), 1);
            assert_eq!(count(&store, "turns"), 0);
        }
    }
    #[test]
    fn review_settings_rejection_rollback_preserves_claim_and_foreign_unknown_stays_blocked() {
        let (_file, store, source, target) = fixture();
        let (guard, input) = guarded_input(&store, source, 1);
        admit(&store, &input);
        store.claim_shared_input(source, 100, 1).unwrap();
        store.mark_update_queued(1).unwrap();
        store
            .set_session_reasoning_effort(source, Some("high"))
            .unwrap();
        store.conn.lock().unwrap().execute_batch("CREATE TRIGGER reject_receipt BEFORE INSERT ON review_settings_rejections BEGIN SELECT RAISE(ABORT,'synthetic rollback'); END;").unwrap();
        let mut session = store.get_session(source).unwrap().unwrap();
        assert!(
            store
                .start_guarded_turn_with_settings(
                    &mut session,
                    &request(source),
                    None,
                    Some((&guard, 1))
                )
                .is_err()
        );
        assert_eq!(count(&store, "shared_dialog_claims"), 1);
        assert_eq!(count(&store, "review_settings_rejections"), 0);
        assert_eq!(count(&store, "turns"), 0);
        assert!(!store.get_session(source).unwrap().unwrap().busy);
        let (_, foreign) = guarded_input(&store, target, 2);
        admit(&store, &foreign);
        {
            let conn = store.conn.lock().unwrap();
            conn.execute_batch("DROP TRIGGER reject_receipt;").unwrap();
            conn.execute("INSERT INTO shared_dialog_claims SELECT 2,link_id,target_session_id,'unknown','foreign' FROM shared_dialog_links",[]).unwrap();
            conn.execute(
                "UPDATE incoming_updates SET status='undetermined' WHERE update_id=2",
                [],
            )
            .unwrap();
            conn.execute("UPDATE shared_dialog_links SET lane_state='unknown'", [])
                .unwrap();
        }
        assert!(
            store
                .start_guarded_turn_with_settings(
                    &mut session,
                    &request(source),
                    None,
                    Some((&guard, 1))
                )
                .unwrap_err()
                .is::<RejectedBeforeStart>()
        );
        assert_eq!(count(&store, "shared_dialog_claims"), 1);
        let (_, fresh) = guarded_input(&store, target, 3);
        admit(&store, &fresh);
        assert_eq!(store.claim_shared_input(target, 100, 3).unwrap(), "unknown");
        let conn = store.conn.lock().unwrap();
        assert_eq!(
            conn.query_row(
                "SELECT state,instance_id FROM shared_dialog_claims WHERE update_id=2",
                [],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            )
            .unwrap(),
            ("unknown".into(), "foreign".into())
        );
        assert!(
            conn.execute("DELETE FROM review_settings_rejections", [])
                .is_err()
        );
    }
    #[test]
    fn review_settings_strict_wire_cannot_pin_ordinary_or_mixed_sources() {
        let (_file, store, source, _target) = fixture();
        let (_, input) = guarded_input(&store, source, 1);
        assert!(input.validate_review_settings_guard(true, true).is_ok());
        assert!(input.prepared_material_steer_prompt(true, true).is_none());
        assert!(input.validate_review_settings_guard(false, true).is_err());
        assert!(input.validate_review_settings_guard(true, false).is_err());
        let good = serde_json::to_value(&input).unwrap();
        let mut null_guard = good.clone();
        null_guard["brazikai_batch"]["review_settings_guard"] = Value::Null;
        assert!(serde_json::from_value::<crate::telegram::Update>(null_guard).is_err());
        for (field, value) in [
            ("ownerId", json!(101)),
            ("scope", json!("100:7")),
            ("version", json!(2)),
            ("expectedEffectiveDigest", json!("malformed")),
            ("threadId", json!(null)),
            ("proof", json!("invented")),
        ] {
            let mut bad = good.clone();
            bad["brazikai_batch"]["review_settings_guard"][field] = value;
            assert!(
                serde_json::from_value::<crate::telegram::Update>(bad).map_or(true, |input| input
                    .validate_review_settings_guard(true, true)
                    .is_err())
            );
        }
        let mut ordinary = good.clone();
        ordinary["brazikai_batch"]
            .as_object_mut()
            .unwrap()
            .remove("review_settings_guard");
        ordinary["brazikai_batch"]["batch_id"] = json!("ordinary-material");
        let ordinary: crate::telegram::Update = serde_json::from_value(ordinary).unwrap();
        assert!(
            ordinary
                .validate_review_settings_guard(false, false)
                .is_ok()
        );
        let mut bad = good.clone();
        bad["brazikai_batch"]["batch_id"] = json!("ordinary-material");
        assert!(
            serde_json::from_value::<crate::telegram::Update>(bad)
                .unwrap()
                .validate_review_settings_guard(true, true)
                .is_err()
        );
        let mut bad = good.clone();
        bad["message"]["caption"] = json!("extra");
        bad["brazikai_batch"]["messages"][0] = bad["message"].clone();
        assert!(
            serde_json::from_value::<crate::telegram::Update>(bad)
                .unwrap()
                .validate_review_settings_guard(true, true)
                .is_err()
        );
    }
}
