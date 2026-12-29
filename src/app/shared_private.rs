//! The second private member enters only through ordinary prompts or their own questions.
use super::*;
use crate::shared_private::Output;
use serde_json::json;

impl AppShared {
    pub(super) fn private_output_scope(
        self: &Arc<Self>,
        proof: Output,
    ) -> crate::telegram::PrivateOutputScope {
        let shared = self.clone();
        let input = proof.input.clone();
        crate::telegram::PrivateOutputScope {
            proof,
            current: Arc::new(move || shared.store.private_output_allowed(&input)),
        }
    }
}

impl App {
    pub(super) async fn process_shared_private_control(
        &self,
        update: &crate::telegram::Update,
    ) -> Result<()> {
        let c = update
            .brazikai_shared_private_control
            .as_ref()
            .context("missing private control")?;
        let Some(identity) = &self.shared.config.telegram.shared_private_identity else {
            return Ok(());
        };
        if !self.shared.config.telegram.trusted_broker || !c.verifies_installation(identity) {
            return Ok(());
        }
        let result = async {
            anyhow::ensure!(
                !update.has_other_shared_private_route()
                    && update.brazikai_shared_private_input.is_none()
                    && update.message.is_none()
                    && update.callback_query.is_none()
                    && update.brazikai_batch.is_none()
                    && update.brazikai_question_reply.is_none(),
                "mixed private control"
            );
            anyhow::ensure!(
                self.shared.config.startup_admin_ids.contains(&c.owner_id)
                    && self
                        .shared
                        .store
                        .get_user(c.owner_id)?
                        .is_some_and(|u| u.allowed && u.role == UserRole::Admin),
                "private link owner unavailable"
            );
            if let Some((source, target)) = c.validate()? {
                // A request recovered after a lost result reads its committed receipt even while busy.
                if !self.shared.store.private_shared_scope(source)? {
                    let session = self
                        .shared
                        .store
                        .get_session(source)?
                        .context("missing private source")?;
                    let thread = session
                        .codex_thread_id
                        .as_deref()
                        .context("missing private source thread")?;
                    anyhow::ensure!(
                        Some(session.id) == c.expected_session_id
                            && Some(thread) == c.expected_thread_id.as_deref(),
                        "private source selection changed"
                    );
                    let read = self
                        .shared
                        .codex
                        .conversation_read(
                            "thread/read",
                            json!({"threadId":thread,"includeTurns":false}),
                        )
                        .await?;
                    anyhow::ensure!(
                        read["thread"]["id"] == thread
                            && read["thread"]["cwd"]
                                .as_str()
                                .is_some_and(|cwd| std::path::Path::new(cwd) == session.cwd)
                            && crate::conversation_control::attachable(&read["thread"]),
                        "private source thread could not be confirmed"
                    );
                }
                let workers = self.workers.lock().await;
                for key in [source, target] {
                    if let Some(worker) = workers.get(&key) {
                        if worker.cancel.lock().unwrap().is_some()
                            || worker.steer.lock().unwrap().is_some()
                        {
                            anyhow::ensure!(
                                self.shared.store.private_shared_scope(key)?,
                                "private scope has active worker"
                            );
                        }
                    }
                }
                return self
                    .shared
                    .store
                    .shared_private_control(c, update.update_id);
            }
            self.shared
                .store
                .shared_private_control(c, update.update_id)
        }
        .await;
        let mut response = json!({
            "version":1,"requestNonce":c.request_nonce,"ownerId":c.owner_id,"workerId":c.worker_id,
            "accountId":c.account_id,"kind":c.kind,"linkId":c.link_id
        });
        match result {
            Ok((receipt, stop)) => {
                if let Some(stop) = stop {
                    let workers = self.workers.lock().await;
                    if let Some(worker) = workers.get(&stop.key) {
                        if let Some(active) = worker
                            .steer
                            .lock()
                            .unwrap()
                            .as_ref()
                            .filter(|turn| turn.turn_id == stop.turn_id)
                        {
                            active.cancel.cancel();
                        }
                    }
                }
                response["result"] = receipt;
            }
            Err(_) => response["error"] = json!({"code":"SHARED_PRIVATE_UNAVAILABLE"}),
        }
        self.shared.telegram.shared_private_result(&response).await
    }

    pub(super) async fn process_shared_private_input(
        &self,
        update: crate::telegram::Update,
    ) -> Result<()> {
        let Some(input) = &update.brazikai_shared_private_input else {
            return Ok(());
        };
        let Some(identity) = &self.shared.config.telegram.shared_private_identity else {
            return Ok(());
        };
        if !self.shared.config.telegram.trusted_broker
            || !self.shared.config.telegram.questions_v2
            || !input.verifies_installation(identity)
            || update.brazikai_shared_private_control.is_some()
            || update.has_other_shared_private_route()
        {
            return Ok(());
        }
        let Ok(key) = input.validate() else {
            return Ok(());
        };
        let Some((message, actor)) = (match (&update.message, &update.callback_query) {
            (Some(message), None) => message.from.as_ref().map(|actor| (message, actor)),
            (None, Some(callback)) => callback
                .message
                .as_ref()
                .map(|message| (message, &callback.from)),
            _ => None,
        }) else {
            return Ok(());
        };
        if actor.is_bot
            || actor.id != input.actor_id
            || message.chat.kind != "private"
            || key != SessionKey::new(message.chat.id, message.message_thread_id)
            || !self.shared.store.private_shared_scope(key)?
        {
            return Ok(());
        }
        let owner = self.shared.store.private_link_owner(key)?;
        if !self.shared.config.startup_admin_ids.contains(&owner)
            || !self
                .shared
                .store
                .get_user(owner)?
                .is_some_and(|u| u.allowed && u.role == UserRole::Admin)
        {
            return Ok(());
        }
        let prepared = update.prepared_material_steer_prompt(
            true,
            self.shared.config.telegram.prepared_material_steer_v1,
        );
        if update.brazikai_batch.is_some() && prepared.is_none() {
            return Ok(());
        }
        let text = message.text.as_deref().unwrap_or_default().trim();
        if let Some(callback) = &update.callback_query {
            let Some((token, index)) = self
                .shared
                .store
                .question_for_message(key, message.message_id)?
            else {
                return Ok(());
            };
            let prefix = format!("q2:{token}:{index}:");
            let Some(option) = callback
                .data
                .as_deref()
                .and_then(|data| data.strip_prefix(&prefix))
                .and_then(|option| option.parse::<usize>().ok())
            else {
                return Ok(());
            };
            let is_current_option = self.shared.store.question_set(&token)?.is_some_and(|set| {
                set.owner == actor.id
                    && !set.revoked
                    && set
                        .request
                        .questions
                        .get(index)
                        .and_then(|question| question.options.as_ref())
                        .is_some_and(|options| option < options.len())
            });
            if !is_current_option {
                return Ok(());
            }
        } else if prepared.is_none()
            && (text.is_empty()
                || (text.starts_with('/') && message.reply_to_message.is_none())
                || !private_text_only(message))
        {
            return Ok(());
        }
        let proof = Output {
            input: input.clone(),
            update_seq: update.update_id,
        };
        crate::telegram::SHARED_PRIVATE_OUTPUT
            .scope(Some(self.shared.private_output_scope(proof)), async {
                if !self.admit_shared_task(key, actor.id).await? {
                    return Ok(());
                }
                if let Some(callback) = &update.callback_query {
                    let _ = self
                        .shared
                        .telegram
                        .answer_callback_query(&callback.id)
                        .await;
                    questions_v2::callback(
                        self,
                        message,
                        actor.id,
                        callback.data.as_deref().unwrap_or_default(),
                    )
                    .await?;
                    return Ok(());
                }
                if prepared.is_none()
                    && questions_v2::text(
                        self,
                        message,
                        actor.id,
                        text,
                        update.brazikai_question_reply.as_ref(),
                    )
                    .await?
                {
                    return Ok(());
                }
                if message.reply_to_message.is_some() || update.brazikai_question_reply.is_some() {
                    return Ok(());
                }
                // Never send a pending device-login code or other owner authentication data.
                if !self.shared.codex.auth_status().await?.authenticated {
                    self.send_status(
                        key.chat_id,
                        message.message_thread_id,
                        "Установке нужно восстановить вход в Codex. Запрос не передан.",
                    )
                    .await?;
                    return Ok(());
                }
                self.enqueue_turn(
                    TurnRequest {
                        session_key: key,
                        from_user_id: actor.id,
                        prompt: prepared.unwrap_or_else(|| text.to_string()),
                        runtime_instructions: None,
                        attachments: vec![],
                        review_mode: None,
                        override_search_mode: None,
                    },
                    "private",
                )
                .await
            })
            .await
    }
}

fn private_text_only(message: &Message) -> bool {
    message.forward_origin.is_none()
        && message.forward_date.is_none()
        && message.document.is_none()
        && message.photo.is_empty()
        && message.voice.is_none()
        && message.audio.is_none()
        && message.video.is_none()
        && message.forum_topic_edited.is_none()
}
