use super::*;
use crate::dialog_control::{Kind, Request};
use serde_json::{Value, json};

impl App {
    pub(super) async fn process_dialog_control(
        &self,
        update: &crate::telegram::Update,
    ) -> Result<()> {
        let c = update
            .brazikai_dialog_control
            .as_ref()
            .context("missing dialog control")?;
        // Every parsed typed denial is a known control outcome, never execution UNKNOWN.
        let result = async {
            anyhow::ensure!(
                self.shared.config.telegram.trusted_broker
                    && self.shared.config.telegram.dialog_control_v1,
                "dialog control disabled"
            );
            c.validate(Utc::now().timestamp_millis())?;
            anyhow::ensure!(
                update.message.is_none()
                    && update.callback_query.is_none()
                    && update.brazikai_batch.is_none()
                    && update.brazikai_group_input.is_none()
                    && update.brazikai_group_control.is_none()
                    && update.brazikai_question_reply.is_none()
                    && update.brazikai_conversation_control.is_none()
                    && update.brazikai_ui_publication.is_none(),
                "mixed dialog control"
            );
            anyhow::ensure!(
                self.shared.config.startup_admin_ids.contains(&c.owner_id)
                    && self
                        .shared
                        .store
                        .get_user(c.owner_id)?
                        .is_some_and(|u| u.allowed && u.role == UserRole::Admin),
                "dialog owner unavailable"
            );
            self.dialog_operation(c, update.update_id).await
        }
        .await;
        let mut response = json!({"version":1,"requestNonce":c.request_nonce,"ownerId":c.owner_id,"actorId":c.actor_id,"scope":c.scope,"kind":c.kind});
        match result {
            Ok(value) => response["result"] = value,
            Err(_) => response["error"] = json!({"code":"DIALOG_UNAVAILABLE"}),
        }
        self.shared.telegram.dialog_result(&response).await
    }
    async fn dialog_operation(&self, c: &Request, update: i64) -> Result<Value> {
        self.shared.store.dialog_control(c, update, false)?;
        if let Some(result) = self.shared.store.dialog_control_result(&c.request_nonce)? {
            return Ok(result);
        }
        let extra = match c.kind {
            Kind::ReadModels | Kind::SetModel => {
                let models = self.shared.codex.read_models().await?;
                if c.kind == Kind::SetModel {
                    if let Some(value) = c.params.value.as_ref().and_then(Value::as_str) {
                        anyhow::ensure!(models.iter().any(|m| m.id == value), "model unavailable");
                    }
                }
                if c.kind == Kind::ReadModels {
                    Some(
                        json!({"models":models.iter().map(|m|json!({"id":m.id,"displayName":m.display_name,"isDefault":m.is_default})).collect::<Vec<_>>()}),
                    )
                } else {
                    None
                }
            }
            Kind::ReadLimits => {
                let limits = self.shared.codex.read_rate_limits().await?;
                // Only numeric public windows, never account IDs, plans or credits.
                let window = |w: &crate::limits::RateLimitWindow| json!({"usedPercent":w.used_percent,"windowMinutes":w.window_minutes,"resetsAt":w.resets_at});
                Some(
                    json!({"limits":limits.as_ref().map(|l|json!({"primary":l.primary.as_ref().map(window),"secondary":l.secondary.as_ref().map(window)}))}),
                )
            }
            _ => None,
        };
        // Rechecks the exact binding and CAS after read-only provider RPCs.
        self.shared
            .store
            .dialog_control_with_metadata(c, update, true, extra)
    }
}
