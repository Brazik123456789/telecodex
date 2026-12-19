use super::*;
use crate::conversation_control::{self as control, Kind, Request};
use serde_json::{Value, json};

impl App {
    pub(super) async fn process_conversation_control(
        &self,
        update: &crate::telegram::Update,
    ) -> Result<()> {
        let request = update
            .brazikai_conversation_control
            .as_ref()
            .context("missing conversation control")?;
        // Only the separately authenticated virtual broker may carry this typed field.
        anyhow::ensure!(
            self.shared.config.telegram.trusted_broker
                && self.shared.config.telegram.conversation_catalog_v1,
            "conversation control requires trusted broker"
        );
        request.validate()?;
        anyhow::ensure!(
            update.brazikai_batch.is_none()
                && update.brazikai_question_reply.is_none()
                && update.callback_query.is_none(),
            "mixed conversation control"
        );
        let message = update.message.as_ref().context("control anchor required")?;
        let from = message.from.as_ref().context("control owner required")?;
        let key = SessionKey::new(message.chat.id, message.message_thread_id);
        anyhow::ensure!(
            request.scope == format!("{}:{}", key.chat_id, key.thread_id),
            "control scope mismatch"
        );
        anyhow::ensure!(
            !from.is_bot && self.shared.config.startup_admin_ids.contains(&from.id),
            "configured control admin required"
        );
        let user = self
            .shared
            .store
            .get_user(from.id)?
            .filter(|u| u.allowed && u.role == UserRole::Admin)
            .context("control admin denied")?;
        let result = self
            .conversation_operation(request, key, user.tg_user_id, update.update_id)
            .await;
        let mut response = json!({"version":1,"requestNonce":request.request_nonce,"scope":request.scope,"kind":request.kind});
        match result {
            Ok(result) => response["result"] = result,
            // Do not leak provider stderr, paths, account or private error payloads.
            Err(_) => response["error"] = json!({"code":"CONVERSATION_UNAVAILABLE"}),
        }
        self.shared.telegram.conversation_result(&response).await
    }

    async fn conversation_operation(
        &self,
        request: &Request,
        key: SessionKey,
        user: i64,
        update_id: i64,
    ) -> Result<Value> {
        let cwd = &self.shared.config.codex.default_cwd;
        let chatgpt = self.shared.config.telegram.conversation_catalog_provider
            == crate::config::ConversationCatalogProvider::Chatgpt;
        let attach_supported = self
            .shared
            .config
            .telegram
            .conversation_catalog_attach_released
            && !self.shared.config.telegram.question_retention_v1;
        if matches!(request.kind, Kind::List) {
            let page = self
                .shared
                .codex
                .conversation_read(
                    "thread/list",
                    self.catalog_list_params(
                        cwd,
                        request.params.cursor.as_deref(),
                        request.params.limit.unwrap_or(8),
                        None,
                    ),
                )
                .await?;
            let threads = page["data"].as_array().context("missing catalog rows")?;
            anyhow::ensure!(threads.len() <= 8, "oversized catalog response");
            let mut rows = Vec::new();
            for thread in threads {
                // Provider-side account filter is mandatory; reject wrong cwd rather than trust it.
                anyhow::ensure!(
                    self.catalog_cwd_matches(thread, cwd, chatgpt),
                    "catalog cwd mismatch"
                );
                let mut row = control::row(thread, attach_supported)?;
                row["targetCwd"] = json!(cwd);
                rows.push(row);
            }
            return Ok(json!({"data":rows,"nextCursor":page["nextCursor"]}));
        }
        let id = request.params.id.as_deref().context("thread ID required")?;
        if matches!(request.kind, Kind::Attach)
            && (!attach_supported || self.shared.store.session_is_shared(key)?)
        {
            return Ok(json!({"id":id,"scope":request.scope,"status":"unsupported"}));
        }
        // A metadata-only read lacks account scope. First prove exact membership through list.
        let page = self
            .shared
            .codex
            .conversation_read(
                "thread/list",
                self.catalog_list_params(cwd, None, 1, Some(id)),
            )
            .await?;
        let listed = page["data"]
            .as_array()
            .context("missing thread membership")?;
        anyhow::ensure!(
            listed.len() == 1
                && listed[0]["id"] == id
                && self.catalog_cwd_matches(&listed[0], cwd, chatgpt),
            "thread not in worker account/project"
        );
        let read = self
            .shared
            .codex
            .conversation_read("thread/read", json!({"threadId":id,"includeTurns":false}))
            .await?;
        let thread = &read["thread"];
        anyhow::ensure!(
            thread["id"] == id && self.catalog_cwd_matches(thread, cwd, chatgpt),
            "thread read mismatch"
        );
        if matches!(request.kind, Kind::History) {
            let page=self.shared.codex.conversation_read("thread/turns/list",json!({"threadId":id,"cursor":request.params.before,"limit":3,"sortDirection":"desc","itemsView":"full"})).await?;
            return control::history(&page, request.params.limit.unwrap_or(6) as usize);
        }
        if !control::attachable(thread) {
            return Ok(json!({"id":id,"scope":request.scope,"status":control::status(thread)}));
        }
        // Read-only operations above never create a native topic/session.
        let session = self
            .shared
            .store
            .ensure_session(key, user, &self.shared.session_defaults)?;
        anyhow::ensure!(session.cwd == *cwd, "target cwd mismatch");
        let local = self
            .shared
            .store
            .attach_catalog_thread(key, user, id, update_id, false)?;
        if local != "attached" {
            return Ok(json!({"id":id,"scope":request.scope,"status":local}));
        }
        if chatgpt {
            self.shared.codex.conversation_adopt(id, cwd).await?;
        }
        let outcome = self
            .shared
            .store
            .attach_catalog_thread(key, user, id, update_id, true)?;
        Ok(json!({"id":id,"scope":request.scope,"status":outcome}))
    }
    fn catalog_list_params(
        &self,
        cwd: &Path,
        cursor: Option<&str>,
        limit: u32,
        id: Option<&str>,
    ) -> Value {
        let mut params = control::list_params(cwd, cursor, limit, id);
        let aliases = &self
            .shared
            .config
            .telegram
            .conversation_catalog_source_cwd_aliases;
        if !aliases.is_empty() {
            params["cwd"] = json!(
                std::iter::once(cwd)
                    .chain(aliases.iter().map(PathBuf::as_path))
                    .collect::<Vec<_>>()
            );
        }
        params
    }

    // ChatGPT remote placement may be unknown; cwd is then the adapter execution location.
    // Aliases are operator config only, never supplied by a Telegram control or model.
    fn catalog_cwd_matches(&self, thread: &Value, cwd: &Path, chatgpt: bool) -> bool {
        thread["cwd"].as_str() == cwd.to_str()
            || self
                .shared
                .config
                .telegram
                .conversation_catalog_source_cwd_aliases
                .iter()
                .any(|p| thread["cwd"].as_str() == p.to_str())
            || (chatgpt && thread["cwd"].is_null())
    }
}
