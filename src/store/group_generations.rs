//! Positive current-generation evidence for linking a used group after owner New.
use super::*;
use crate::group::Control;
use serde_json::Value;

fn addressed(value: &Value, key: SessionKey) -> bool {
    let scope = format!("{}:{}", key.chat_id, key.thread_id);
    for pointer in ["/message", "/callback_query/message"] {
        let m = &value.pointer(pointer).unwrap_or(&Value::Null);
        if m.pointer("/chat/id").and_then(Value::as_i64) == Some(key.chat_id)
            && m.get("message_thread_id")
                .and_then(Value::as_i64)
                .unwrap_or(0)
                == key.thread_id
        {
            return true;
        }
    }
    [
        "/brazikai_group_input/scope",
        "/brazikai_group_control/params/scope",
        "/brazikai_group_control/params/sourceScope",
        "/brazikai_group_control/params/targetScope",
        "/brazikai_dialog_control/scope",
        "/brazikai_conversation_control/scope",
    ]
    .iter()
    .any(|p| value.pointer(p).and_then(Value::as_str) == Some(scope.as_str()))
        || (value
            .pointer("/brazikai_ui_publication/chat_id")
            .and_then(Value::as_i64)
            == Some(key.chat_id)
            && value
                .pointer("/brazikai_ui_publication/thread_id")
                .and_then(Value::as_i64)
                == Some(key.thread_id))
}
fn benign_after_new(value: &Value) -> bool {
    // linkShared can only have been a known pre-commit rejection while this target
    // is still NULL/fresh and no immutable shared membership exists.
    matches!(
        value
            .pointer("/brazikai_group_control/kind")
            .and_then(Value::as_str),
        Some("session" | "sharedSession" | "sharedStatus" | "transferStatus" | "linkShared")
    ) || matches!(
        value
            .pointer("/brazikai_dialog_control/kind")
            .and_then(Value::as_str),
        Some("readSettings" | "readModels" | "readLimits")
    ) || matches!(
        value
            .pointer("/brazikai_conversation_control/kind")
            .and_then(Value::as_str),
        Some("list" | "history")
    )
}
fn origin(
    conn: &Connection,
    update: i64,
    key: SessionKey,
    owner: i64,
    status: &str,
) -> Result<(Control, String)> {
    let (payload, actual): (String, String) = conn.query_row(
        "SELECT payload_json,status FROM incoming_updates WHERE update_id=?1",
        [update],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    anyhow::ensure!(
        actual == status,
        "New receipt is not known at required stage"
    );
    let update: crate::telegram::Update = serde_json::from_str(&payload)?;
    anyhow::ensure!(
        update.message.is_none()
            && update.callback_query.is_none()
            && update.brazikai_batch.is_none()
            && update.brazikai_group_input.is_none()
            && update.brazikai_dialog_control.is_none()
            && update.brazikai_question_reply.is_none()
            && update.brazikai_conversation_control.is_none()
            && update.brazikai_ui_publication.is_none(),
        "mixed New receipt"
    );
    let c = update
        .brazikai_group_control
        .context("New control missing")?;
    c.validate()?;
    anyhow::ensure!(
        c.kind == "newGroup"
            && c.owner_id == owner
            && c.params.scope.as_deref()
                == Some(format!("{}:{}", key.chat_id, key.thread_id).as_str()),
        "New authority differs"
    );
    Ok((c, payload))
}
impl Store {
    pub(super) fn record_group_new_generation(
        &self,
        conn: &Connection,
        key: SessionKey,
        session: i64,
        owner: i64,
        update: i64,
        nonce: &str,
    ) -> Result<()> {
        let (control, _) = origin(conn, update, key, owner, "processing")?;
        let instance: String = conn.query_row(
            "SELECT instance_id FROM incoming_updates WHERE update_id=?1",
            [update],
            |r| r.get(0),
        )?;
        anyhow::ensure!(
            update > 0 && instance == self.instance_id && control.request_nonce == nonce,
            "New origin changed"
        );
        let recorded=conn.execute("INSERT INTO group_new_generations SELECT s.id,s.manual_generation,s.creator_user_id,s.chat_id,s.thread_id,g.binding_epoch,s.cwd,COALESCE((SELECT MAX(id) FROM turns WHERE session_id=s.id),0),?2,?3 FROM sessions s JOIN group_bindings g ON g.session_id=s.id AND g.owner_id=s.creator_user_id WHERE s.id=?1 AND s.creator_user_id=?4 AND s.codex_thread_id IS NULL AND s.force_fresh_thread=1 AND s.busy=0",params![session,update,nonce,owner])?;
        anyhow::ensure!(recorded == 1, "exact New boundary was not recorded");
        Ok(())
    }
    pub(super) fn group_scope_uncertainty(
        conn: &Connection,
        key: SessionKey,
        exclude: i64,
    ) -> Result<()> {
        let mut query=conn.prepare("SELECT payload_json FROM incoming_updates WHERE update_id!=?1 AND status IN('received','processing','queued','steering','answering','started','undetermined','question_saved')")?;
        for row in query.query_map([exclude], |r| r.get::<_, String>(0))? {
            anyhow::ensure!(
                !addressed(&serde_json::from_str(&row?)?, key),
                "scope has pending or unknown typed input"
            );
        }
        Ok(())
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) fn qualify_fresh_group_target(
        conn: &Connection,
        key: SessionKey,
        session: i64,
        owner: i64,
        generation: i64,
        group: i64,
        cwd: &str,
        link_update: i64,
    ) -> Result<()> {
        let boundary: Option<i64> = conn.query_row(
            "SELECT MAX(id) FROM turns WHERE session_id=?1",
            [session],
            |r| r.get(0),
        )?;
        let Some(last_turn) = boundary else {
            return Ok(());
        }; // Literal never-used target is unchanged.
        let fresh: bool=conn.query_row("SELECT EXISTS(SELECT 1 FROM sessions s JOIN group_bindings g ON g.session_id=s.id WHERE s.id=?1 AND s.creator_user_id=?2 AND s.chat_id=?3 AND s.thread_id=?4 AND s.manual_generation=?5 AND g.binding_epoch=?6 AND g.owner_id=?2 AND s.cwd=?7 AND s.codex_thread_id IS NULL AND s.force_fresh_thread=1 AND s.busy=0) AND NOT EXISTS(SELECT 1 FROM shared_dialog_links WHERE ?1 IN(source_session_id,target_session_id))",params![session,owner,key.chat_id,key.thread_id,generation,group,cwd],|r|r.get(0))?;
        anyhow::ensure!(
            fresh && generation > 0 && group > 1,
            "used target lacks exact fresh New generation"
        );
        let recorded:Option<(i64,i64,String)>=conn.query_row("SELECT turn_boundary,native_update_id,request_nonce FROM group_new_generations WHERE session_id=?1 AND manual_generation=?2 AND owner_id=?3 AND chat_id=?4 AND topic_id=?5 AND group_epoch=?6 AND cwd=?7",params![session,generation,owner,key.chat_id,key.thread_id,group,cwd],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
        let (turn_boundary, new_update) = if let Some((boundary, update, nonce)) = recorded {
            let (c, _) = origin(conn, update, key, owner, "handled")?;
            anyhow::ensure!(c.request_nonce == nonce, "New boundary nonce differs");
            (boundary, update)
        } else {
            let newer: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM group_new_generations WHERE session_id=?1)",
                [session],
                |r| r.get(0),
            )?;
            anyhow::ensure!(!newer, "New boundary does not match current generation");
            Self::qualify_legacy_group_new(
                conn, key, session, owner, generation, group, cwd, last_turn,
            )?
        };
        anyhow::ensure!(
            last_turn <= turn_boundary && (link_update <= 0 || new_update < link_update),
            "target activity after New boundary"
        );
        let invalid:bool=conn.query_row("SELECT EXISTS(SELECT 1 FROM turns t WHERE t.session_id=?1 AND (t.id>?2 OR t.status!='completed' OR NOT EXISTS(SELECT 1 FROM incoming_updates u WHERE u.turn_id=t.id AND u.status='settled' AND u.update_id<?3) OR EXISTS(SELECT 1 FROM incoming_updates u WHERE u.turn_id=t.id AND (u.status!='settled' OR u.update_id>=?3))))",params![session,turn_boundary,new_update],|r|r.get(0))?;
        anyhow::ensure!(!invalid, "target history is not wholly known before New");
        let mut query = conn.prepare(
            "SELECT payload_json,status FROM incoming_updates WHERE update_id>?1 AND update_id!=?2",
        )?;
        for row in query.query_map(params![new_update, link_update], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })? {
            let (payload, status) = row?;
            let value: Value = serde_json::from_str(&payload)?;
            anyhow::ensure!(
                !addressed(&value, key) || (status == "handled" && benign_after_new(&value)),
                "target activity after owner New"
            );
        }
        Ok(())
    }
    #[allow(clippy::too_many_arguments)]
    fn qualify_legacy_group_new(
        conn: &Connection,
        key: SessionKey,
        session: i64,
        owner: i64,
        generation: i64,
        group: i64,
        cwd: &str,
        last_turn: i64,
    ) -> Result<(i64, i64)> {
        let transfer:bool=conn.query_row("SELECT EXISTS(SELECT 1 FROM group_transfers WHERE json_extract(receipt,'$.sessionId')=?1 OR json_extract(receipt,'$.sourceScope')=?2 OR json_extract(receipt,'$.targetScope')=?2) OR EXISTS(SELECT 1 FROM group_closed_scopes WHERE chat_id=?3 AND thread_id=?4)",params![session,format!("{}:{}",key.chat_id,key.thread_id),key.chat_id,key.thread_id],|r|r.get(0))?;
        anyhow::ensure!(
            !transfer,
            "legacy New has transfer/recreated-scope ambiguity"
        );
        let mut query=conn.prepare("SELECT update_id FROM incoming_updates WHERE json_extract(payload_json,'$.brazikai_group_control.kind')='newGroup' AND json_extract(payload_json,'$.brazikai_group_control.params.scope')=?1 ORDER BY update_id")?;
        let updates = query
            .query_map([format!("{}:{}", key.chat_id, key.thread_id)], |r| {
                r.get::<_, i64>(0)
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        // Group epoch starts at 1. With no transfer/shared path, ONLY successful
        // New increments it. Exact all-attempt count excludes even handled rejects.
        anyhow::ensure!(
            updates.len() as i64 == group - 1,
            "legacy New epoch provenance is ambiguous"
        );
        for update in &updates {
            origin(conn, *update, key, owner, "handled")?;
        }
        let new_update = *updates.last().context("legacy New missing")?;
        let (raw, digest): (String, String) = conn.query_row(
            "SELECT snapshot_json,digest FROM turn_settings WHERE turn_id=?1",
            [last_turn],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let anchor: Value = serde_json::from_str(&raw)?;
        anyhow::ensure!(
            anchor["version"] == 1 && crate::dialog_control::digest(&anchor) == digest,
            "legacy snapshot digest/version differs"
        );
        anyhow::ensure!(
            anchor["sessionId"] == session
                && anchor["ownerId"] == owner
                && anchor["scope"] == format!("{}:{}", key.chat_id, key.thread_id)
                && anchor["bindingEpoch"].as_i64() == Some(generation - 1)
                && anchor["groupEpoch"].as_i64() == Some(group - 1)
                && anchor["cwd"] == cwd
                && anchor["threadId"].as_str().is_some_and(|s| !s.is_empty()),
            "latest legacy turn is not the exact old-generation anchor"
        );
        let mut snapshots=conn.prepare("SELECT ts.snapshot_json,ts.digest FROM turn_settings ts JOIN turns t ON t.id=ts.turn_id WHERE t.session_id=?1")?;
        for row in snapshots.query_map([session], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })? {
            let (raw, digest) = row?;
            let snapshot: Value = serde_json::from_str(&raw)?;
            anyhow::ensure!(
                crate::dialog_control::digest(&snapshot) == digest
                    && snapshot["version"] == 1
                    && snapshot["sessionId"] == session
                    && snapshot["ownerId"] == owner
                    && snapshot["scope"] == format!("{}:{}", key.chat_id, key.thread_id)
                    && snapshot["cwd"] == cwd
                    && snapshot["bindingEpoch"]
                        .as_i64()
                        .is_some_and(|epoch| epoch < generation)
                    && snapshot["groupEpoch"]
                        .as_i64()
                        .is_some_and(|epoch| epoch < group),
                "legacy prefix snapshot is not the old generation"
            );
        }
        let ordinary:bool=conn.query_row("SELECT EXISTS(SELECT 1 FROM incoming_updates u WHERE u.turn_id=?1 AND u.status='settled' AND u.update_id<?2 AND json_extract(u.payload_json,'$.message') IS NOT NULL AND json_extract(u.payload_json,'$.brazikai_question_reply') IS NULL AND json_extract(u.payload_json,'$.callback_query') IS NULL AND NOT EXISTS(SELECT 1 FROM question_answers q WHERE q.update_id=u.update_id))",params![last_turn,new_update],|r|r.get(0))?;
        anyhow::ensure!(ordinary, "legacy anchor is inherited or uncorrelated");
        Ok((last_turn, new_update))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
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
    fn message(id: i64, key: SessionKey) -> crate::telegram::Update {
        serde_json::from_value(json!({"update_id":id,"message":{"message_id":id,"from":{"id":100,"is_bot":false,"first_name":"Owner"},"chat":{"id":key.chat_id,"type":if key.chat_id>0{"private"}else{"supergroup"}},"message_thread_id":key.thread_id,"text":"old ordinary task"}})).unwrap()
    }
    fn completed(store: &Store, key: SessionKey, update: i64, snapshot: bool) -> i64 {
        store.admit_update(&message(update, key)).unwrap();
        store.begin_update(update).unwrap();
        store.mark_update_queued(update).unwrap();
        let mut session = store.get_session(key).unwrap().unwrap();
        let request = TurnRequest {
            session_key: key,
            from_user_id: 100,
            prompt: format!("history {update}"),
            runtime_instructions: None,
            attachments: vec![],
            review_mode: None,
            override_search_mode: None,
        };
        let turn = if snapshot {
            store
                .start_turn_with_settings(&mut session, &request, None)
                .unwrap()
        } else {
            store.record_turn_started(session.id, &request).unwrap()
        };
        store.link_update_turn(update, turn).unwrap();
        store
            .record_turn_finished(turn, "completed", Some("old retained output"))
            .unwrap();
        store.set_session_busy(key, false).unwrap();
        turn
    }
    fn new(store: &Store, key: SessionKey, update: i64, legacy: bool) {
        let nonce = Uuid::now_v7().to_string();
        let u=serde_json::from_value(json!({"update_id":update,"brazikai_group_control":{"version":1,"requestNonce":nonce,"ownerId":100,"kind":"newGroup","params":{"scope":format!("{}:{}",key.chat_id,key.thread_id)}}})).unwrap();
        store.admit_update(&u).unwrap();
        store.begin_update(update).unwrap();
        if legacy {
            store.group_new_session(key, 100).unwrap();
        } else {
            store
                .group_new_session_from_update(key, 100, Some((update, &nonce)))
                .unwrap();
        }
        store.finish_update_dispatch(update, true).unwrap();
    }
    fn fixture(
        legacy: bool,
    ) -> (
        tempfile::NamedTempFile,
        Store,
        Control,
        SessionKey,
        SessionKey,
    ) {
        fixture_with_anchor(legacy, true)
    }
    fn fixture_with_anchor(
        legacy: bool,
        snapshot_anchor: bool,
    ) -> (
        tempfile::NamedTempFile,
        Store,
        Control,
        SessionKey,
        SessionKey,
    ) {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let store = Store::open(tmp.path(), &[100], &defaults()).unwrap();
        store.configure_dialog_settings(true).unwrap();
        let source = SessionKey::new(100, None);
        let target = SessionKey::new(-100, Some(7));
        store.ensure_session(source, 100, &defaults()).unwrap();
        store
            .attach_session_codex_thread(source, "native-source")
            .unwrap();
        store
            .set_session_model(source, Some("source-model"))
            .unwrap();
        store
            .set_session_reasoning_effort(source, Some("high"))
            .unwrap();
        store.group_bind(target, 100, &defaults()).unwrap();
        store
            .set_session_codex_thread(target, "old-native-group")
            .unwrap();
        for update in 1..=6 {
            completed(&store, target, update, update == 6 && snapshot_anchor);
        }
        new(&store, target, 100, legacy);
        let from = store.group_session(source, 100).unwrap();
        let to = store.group_session(target, 100).unwrap();
        let c=serde_json::from_value(json!({"version":1,"requestNonce":Uuid::now_v7(),"ownerId":100,"kind":"linkShared","params":{"linkId":Uuid::now_v7(),"sourceScope":"100:0","targetScope":"-100:7","expectedSessionId":from["sessionId"],"expectedBindingEpoch":from["bindingEpoch"],"expectedTargetSessionId":to["sessionId"],"expectedTargetBindingEpoch":to["bindingEpoch"],"expectedGroupEpoch":to["groupEpoch"],"expectedThreadId":from["threadId"],"expectedCwd":from["cwd"]}})).unwrap();
        (tmp, store, c, source, target)
    }
    fn history(store: &Store) -> Vec<(i64, String, String, Option<String>)> {
        store
            .conn
            .lock()
            .unwrap()
            .prepare("SELECT id,prompt,status,assistant_text FROM turns ORDER BY id")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }
    #[test]
    fn fresh_group_link_accepts_exact_new_boundary_or_strict_legacy_prefix_and_preserves_history() {
        for legacy in [false, true] {
            let (tmp, store, c, source, target) = fixture(legacy);
            let before = history(&store);
            let source_settings = store.dialog_settings(source).unwrap();
            let original_snapshot: String = store
                .conn
                .lock()
                .unwrap()
                .query_row(
                    "SELECT snapshot_json FROM turn_settings ORDER BY turn_id DESC LIMIT 1",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            store.conn.lock().unwrap().execute_batch("CREATE TRIGGER reject_link BEFORE INSERT ON shared_dialog_links BEGIN SELECT RAISE(ABORT,'rollback fixture'); END;").unwrap();
            assert!(store.link_shared(&c, 200).is_err());
            assert!(
                store
                    .get_session(target)
                    .unwrap()
                    .unwrap()
                    .codex_thread_id
                    .is_none()
            );
            assert_eq!(history(&store), before);
            store
                .conn
                .lock()
                .unwrap()
                .execute_batch("DROP TRIGGER reject_link")
                .unwrap();
            store.release_instance_lock().unwrap();
            drop(store);
            let store = Store::open(tmp.path(), &[100], &defaults()).unwrap();
            store.configure_dialog_settings(true).unwrap();
            let receipt = store.link_shared(&c, 200).unwrap();
            assert_eq!(receipt["status"], "linked");
            assert_eq!(history(&store), before);
            assert_eq!(
                store
                    .get_session(target)
                    .unwrap()
                    .unwrap()
                    .codex_thread_id
                    .as_deref(),
                Some("native-source")
            );
            let target_settings = store.dialog_settings(target).unwrap();
            for field in ["settingsId", "revision", "model", "effort", "digest"] {
                assert_eq!(target_settings[field], source_settings[field], "{field}");
            }
            assert_eq!(store.link_shared(&c, 201).unwrap(), receipt);
            assert_eq!(
                store
                    .conn
                    .lock()
                    .unwrap()
                    .query_row(
                        "SELECT snapshot_json FROM turn_settings ORDER BY turn_id DESC LIMIT 1",
                        [],
                        |r| r.get::<_, String>(0)
                    )
                    .unwrap(),
                original_snapshot
            );
        }
    }
    #[test]
    fn fresh_group_link_rejects_stale_unproven_or_post_new_activity_without_mutating_history() {
        for legacy in [false, true] {
            for reason in [
                "generation",
                "group_epoch",
                "owner",
                "scope",
                "force_fresh",
                "busy",
                "ordinary_after",
                "turn_after",
                "typed_unknown",
                "origin_unknown",
                "question",
                "old_failed",
            ] {
                let (_tmp, store, c, _source, target) = fixture(legacy);
                let sid = store.get_session(target).unwrap().unwrap().id;
                match reason {
                    "generation" => {
                        store.conn.lock().unwrap().execute("UPDATE sessions SET manual_generation=manual_generation+1 WHERE id=?1",[sid]).unwrap();
                    }
                    "group_epoch" => {
                        store.conn.lock().unwrap().execute("UPDATE group_bindings SET binding_epoch=binding_epoch+1 WHERE session_id=?1",[sid]).unwrap();
                    }
                    "owner" => {
                        store
                            .conn
                            .lock()
                            .unwrap()
                            .execute("UPDATE sessions SET creator_user_id=101 WHERE id=?1", [sid])
                            .unwrap();
                    }
                    "scope" => {
                        store
                            .conn
                            .lock()
                            .unwrap()
                            .execute("UPDATE sessions SET thread_id=8 WHERE id=?1", [sid])
                            .unwrap();
                    }
                    "force_fresh" => {
                        store
                            .conn
                            .lock()
                            .unwrap()
                            .execute(
                                "UPDATE sessions SET force_fresh_thread=0 WHERE id=?1",
                                [sid],
                            )
                            .unwrap();
                    }
                    "busy" => store.set_session_busy(target, true).unwrap(),
                    "ordinary_after" => {
                        store.admit_update(&message(101, target)).unwrap();
                        store.begin_update(101).unwrap();
                        store.finish_update_dispatch(101, true).unwrap();
                    }
                    "turn_after" => {
                        completed(&store, target, 101, true);
                    }
                    "typed_unknown" => {
                        let u=serde_json::from_value(json!({"update_id":101,"brazikai_group_control":{"version":1,"requestNonce":Uuid::now_v7(),"ownerId":100,"kind":"session","params":{"scope":"-100:7"}}})).unwrap();
                        store.admit_update(&u).unwrap();
                        store.begin_update(101).unwrap();
                        store.finish_update_dispatch(101, false).unwrap();
                    }
                    "origin_unknown" => {
                        store.conn.lock().unwrap().execute("UPDATE incoming_updates SET status='undetermined' WHERE update_id=100",[]).unwrap();
                    }
                    "old_failed" => {
                        store
                            .conn
                            .lock()
                            .unwrap()
                            .execute("UPDATE turns SET status='failed' WHERE id=1", [])
                            .unwrap();
                    }
                    "question" => {
                        store.conn.lock().unwrap().execute("INSERT INTO question_sets_v2(token,chat_id,topic_id,owner_id,local_turn,session_id,binding_epoch,request_id,request_json,revoked) VALUES('pending',-100,7,100,1,?1,1,'r','{}',0)",[sid]).unwrap();
                        store.conn.lock().unwrap().execute("INSERT INTO question_items_v2(token,question_id,question_index) VALUES('pending','q',0)",[]).unwrap();
                    }
                    _ => unreachable!(),
                }
                let before = history(&store);
                assert!(
                    store.link_shared(&c, 200).is_err(),
                    "legacy={legacy} {reason}"
                );
                assert_eq!(history(&store), before);
                assert!(!store.session_is_shared(target).unwrap());
            }
        }
    }
    #[test]
    fn fresh_group_legacy_rejects_failed_new_count_missing_anchor_and_uncorrelated_prefix() {
        for reason in [
            "extra_rejected_new",
            "missing_prefix_origin",
            "late_origin",
            "missing_anchor",
            "inherited_anchor",
            "foreign_new",
        ] {
            let (_tmp, store, c, _source, target) =
                fixture_with_anchor(true, reason != "missing_anchor");
            match reason {
                "extra_rejected_new" => {
                    let u=serde_json::from_value(json!({"update_id":99,"brazikai_group_control":{"version":1,"requestNonce":Uuid::now_v7(),"ownerId":100,"kind":"newGroup","params":{"scope":"-100:7"}}})).unwrap();
                    store.admit_update(&u).unwrap();
                    store.begin_update(99).unwrap();
                    store.finish_update_dispatch(99, true).unwrap();
                }
                "missing_prefix_origin" => {
                    store
                        .conn
                        .lock()
                        .unwrap()
                        .execute(
                            "UPDATE incoming_updates SET turn_id=NULL WHERE update_id=1",
                            [],
                        )
                        .unwrap();
                }
                "late_origin" => {
                    store
                        .conn
                        .lock()
                        .unwrap()
                        .execute(
                            "UPDATE incoming_updates SET update_id=101 WHERE update_id=1",
                            [],
                        )
                        .unwrap();
                }
                "missing_anchor" => {}
                "inherited_anchor" => {
                    store
                        .conn
                        .lock()
                        .unwrap()
                        .execute("INSERT INTO question_answers VALUES(6,6,'r')", [])
                        .unwrap();
                }
                "foreign_new" => {
                    let raw: String = store
                        .conn
                        .lock()
                        .unwrap()
                        .query_row(
                            "SELECT payload_json FROM incoming_updates WHERE update_id=100",
                            [],
                            |r| r.get(0),
                        )
                        .unwrap();
                    let mut value: Value = serde_json::from_str(&raw).unwrap();
                    value["brazikai_group_control"]["ownerId"] = json!(101);
                    store
                        .conn
                        .lock()
                        .unwrap()
                        .execute(
                            "UPDATE incoming_updates SET payload_json=?1 WHERE update_id=100",
                            [value.to_string()],
                        )
                        .unwrap();
                }
                _ => unreachable!(),
            }
            assert!(store.link_shared(&c, 200).is_err(), "{reason}");
            assert!(!store.session_is_shared(target).unwrap());
        }
    }
}
