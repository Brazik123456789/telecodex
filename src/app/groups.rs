use super::*;
use crate::group;
use serde_json::json;

impl App {
    pub(super) async fn process_group_control(
        &self,
        update: &crate::telegram::Update,
    ) -> Result<()> {
        let c = update
            .brazikai_group_control
            .as_ref()
            .context("missing group control")?;
        anyhow::ensure!(
            self.shared.config.telegram.trusted_broker
                && self.shared.config.telegram.group_control_v1,
            "group control disabled"
        );
        c.validate()?;
        anyhow::ensure!(
            update.brazikai_dialog_control.is_none()
                && update.message.is_none()
                && update.callback_query.is_none()
                && update.brazikai_batch.is_none()
                && update.brazikai_question_reply.is_none()
                && update.brazikai_conversation_control.is_none()
                && update.brazikai_group_input.is_none()
                && update.brazikai_ui_publication.is_none(),
            "mixed group control"
        );
        anyhow::ensure!(
            self.shared.config.startup_admin_ids.contains(&c.owner_id)
                && self
                    .shared
                    .store
                    .get_user(c.owner_id)?
                    .is_some_and(|u| u.allowed && u.role == UserRole::Admin),
            "group owner denied"
        );
        let result = async {
            match c.kind.as_str() {
                "linkShared" => {
                    let source = group::scope(
                        c.params
                            .source_scope
                            .as_deref()
                            .context("source required")?,
                    )?;
                    let target = group::scope(
                        c.params
                            .target_scope
                            .as_deref()
                            .context("target required")?,
                    )?;
                    let workers = self.workers.lock().await;
                    for key in [source, target] {
                        if let Some(worker) = workers.get(&key) {
                            anyhow::ensure!(
                                worker.cancel.lock().unwrap().is_none()
                                    && worker.steer.lock().unwrap().is_none(),
                                "scope has active worker"
                            );
                        }
                    }
                    self.shared.store.link_shared(c, update.update_id)
                }
                "sharedStatus" => self.shared.store.shared_status(
                    c.params.link_id.as_deref().context("link ID required")?,
                    c.owner_id,
                ),
                "sharedSession" => self.shared.store.shared_session(
                    group::scope(c.params.scope.as_deref().context("scope required")?)?,
                    c.owner_id,
                ),
                "bindGroup" => self.shared.store.group_bind(
                    group::scope(c.params.scope.as_deref().context("scope required")?)?,
                    c.owner_id,
                    &self.shared.session_defaults,
                ),
                "newGroup" => {
                    let key = group::scope(c.params.scope.as_deref().context("scope required")?)?;
                    let workers = self.workers.lock().await;
                    if let Some(worker) = workers.get(&key) {
                        anyhow::ensure!(
                            worker.cancel.lock().unwrap().is_none()
                                && worker.steer.lock().unwrap().is_none(),
                            "scope has active worker"
                        );
                    }
                    self.shared.store.group_new_session_from_update(
                        key,
                        c.owner_id,
                        Some((update.update_id, &c.request_nonce)),
                    )
                }
                "session" => {
                    let key = group::scope(c.params.scope.as_deref().context("scope required")?)?;
                    let mut receipt = self.shared.store.group_session(key, c.owner_id)?;
                    let session = self
                        .shared
                        .store
                        .get_session(key)?
                        .context("session missing")?;
                    receipt["title"] = json!(titles::display_title(&self.shared, &session)?);
                    Ok(receipt)
                }
                "transferStatus" => {
                    let receipt = self.shared.store.group_transfer_status(
                        c.params
                            .transfer_id
                            .as_deref()
                            .context("transfer ID required")?,
                    )?;
                    anyhow::ensure!(
                        receipt["status"] == "absent" || receipt["ownerId"] == c.owner_id,
                        "transfer owner differs"
                    );
                    Ok(receipt)
                }
                "transfer" => {
                    let source = group::scope(
                        c.params
                            .source_scope
                            .as_deref()
                            .context("source required")?,
                    )?;
                    let target = group::scope(
                        c.params
                            .target_scope
                            .as_deref()
                            .context("target required")?,
                    )?;
                    let mut workers = self.workers.lock().await;
                    for key in [source, target] {
                        if let Some(worker) = workers.get(&key) {
                            anyhow::ensure!(
                                worker.cancel.lock().unwrap().is_none()
                                    && worker.steer.lock().unwrap().is_none(),
                                "scope has active worker"
                            );
                        }
                    }
                    let receipt = self.shared.store.group_transfer(c, update.update_id)?;
                    workers.remove(&source);
                    workers.remove(&target);
                    Ok(receipt)
                }
                _ => bail!("unsupported group control"),
            }
        }
        .await;
        let mut response =
            json!({"version":1,"requestNonce":c.request_nonce,"ownerId":c.owner_id,"kind":c.kind});
        match result {
            Ok(value) => response["result"] = value,
            Err(_) => response["error"] = json!({"code":"GROUP_UNAVAILABLE"}),
        }
        self.shared.telegram.group_result(&response).await
    }

    pub(super) async fn process_group_input(&self, update: crate::telegram::Update) -> Result<()> {
        anyhow::ensure!(
            self.shared.config.telegram.trusted_broker
                && self.shared.config.telegram.group_material_v1
                && self.shared.config.telegram.prepared_material_steer_v1,
            "group material disabled"
        );
        let authority = update
            .brazikai_group_input
            .as_ref()
            .context("group authority missing")?;
        let key = authority.validate()?;
        anyhow::ensure!(
            update.brazikai_dialog_control.is_none()
                && update.callback_query.is_none()
                && update.brazikai_question_reply.is_none()
                && update.brazikai_conversation_control.is_none()
                && update.brazikai_group_control.is_none()
                && update.brazikai_ui_publication.is_none(),
            "group material cannot carry control"
        );
        let prompt = update
            .prepared_material_steer_prompt(true, true)
            .context("group input requires pure prepared material")?;
        let message = update.message.as_ref().context("group message missing")?;
        let author = message.from.as_ref().context("group author missing")?;
        anyhow::ensure!(
            !author.is_bot
                && author.id == authority.author_id
                && SessionKey::new(message.chat.id, message.message_thread_id) == key
                && matches!(message.chat.kind.as_str(), "group" | "supergroup"),
            "group author/scope differs"
        );
        anyhow::ensure!(
            message.text.as_deref()
                == Some(&format!(
                    "Материалы пользователя\n[BRAZIKAI_MATERIAL_V1:{}]",
                    authority.material_receipt
                )),
            "group material receipt differs"
        );
        anyhow::ensure!(
            self.shared
                .config
                .startup_admin_ids
                .contains(&authority.owner_id)
                && self
                    .shared
                    .store
                    .get_user(authority.owner_id)?
                    .is_some_and(|u| u.allowed && u.role == UserRole::Admin),
            "group owner unavailable"
        );
        self.shared
            .store
            .admit_group_authority(update.update_id, authority)?;
        let session = self
            .shared
            .store
            .get_session(key)?
            .context("bound group session missing")?;
        if !self.admit_shared_task(key, author.id).await? {
            return Ok(());
        }
        if !self
            .ensure_codex_authenticated(key.chat_id, message.message_thread_id)
            .await?
        {
            return Ok(());
        }
        if self.try_steer_active_turn(key, author.id, &prompt).await? {
            return Ok(());
        }
        self.enqueue_turn(
            TurnRequest {
                session_key: session.key,
                from_user_id: author.id,
                prompt,
                runtime_instructions: None,
                attachments: vec![],
                review_mode: None,
                override_search_mode: None,
            },
            &message.chat.kind,
        )
        .await
    }
}
