//! The private proof is checked on native facts at enqueue and again before RPC writes.
use super::*;
use crate::question_retention as wire;
use crate::store::questions::QuestionSet;

/// One-shot startup readback after Store::open owns its instance lease. This
/// confirms current applied edges only; it never creates/dispatches/replays input.
pub(super) async fn recover(
    store: &Store,
    telegram: &TelegramClient,
    config: &crate::config::TelegramConfig,
) -> Result<()> {
    let Some(issuer) = config.retention_issuer()? else {
        return Ok(());
    };
    for (edge, prepared) in store.pending_retention_bindings()? {
        confirm(store, telegram, &issuer, edge, &prepared).await?;
    }
    Ok(())
}
async fn confirm(
    store: &Store,
    telegram: &TelegramClient,
    issuer: &wire::Issuer,
    edge: i64,
    prepared: &wire::BindingProof,
) -> Result<()> {
    if &prepared.issuer != issuer {
        bail!("stored retention transition issuer differs from pinned configuration");
    }
    let request = wire::ConfirmRequest {
        schema: 1,
        purpose: "confirm_binding".into(),
        transition_id: prepared.transition_id.clone(),
        native_edge_id: edge,
        session_id: prepared.session_id,
        target_binding_epoch: prepared.target_binding_epoch,
        manual_generation: prepared.manual_generation,
    };
    let proof: wire::BindingProof = telegram.question_retention(&request).await?;
    proof.validate_confirm(prepared, edge)?;
    store.confirm_retention_binding(edge, &proof)
}

pub(super) async fn binding(
    shared: &AppShared,
    key: SessionKey,
    owner: i64,
    target: &str,
) -> Result<()> {
    let Some(issuer) = shared.config.telegram.retention_issuer()? else {
        return shared.store.set_session_codex_thread(key, target);
    };
    let current = shared.store.retention_session(key)?;
    if current.thread.as_deref() != Some(target) {
        if current.force_fresh || current.thread.is_none() {
            return shared.store.set_session_codex_thread(key, target);
        }
        let request = wire::BindingRequest {
            schema: 1,
            purpose: "prepare_binding".into(),
            session_id: current.id,
            owner_id: owner,
            chat_id: key.chat_id,
            topic_id: key.thread_id,
            source_thread: current.thread.context("source binding unavailable")?,
            target_thread: target.into(),
            source_binding_epoch: current.binding_epoch,
            manual_generation: current.manual_generation,
        };
        let proof: wire::BindingProof = shared.telegram.question_retention(&request).await?;
        proof.validate_prepare(&request, &issuer)?;
        shared.store.apply_retention_binding(&request, &proof)?;
    }
    if let Some((id, prepared)) = shared.store.pending_retention_binding(key)? {
        confirm(&shared.store, &shared.telegram, &issuer, id, &prepared).await?;
    }
    Ok(())
}

pub(super) async fn enqueue(
    shared: &AppShared,
    set: &QuestionSet,
    index: usize,
    update: i64,
    value: &str,
    kind: wire::DispatchKind,
) -> Result<()> {
    let issuer = shared
        .config
        .telegram
        .retention_issuer()?
        .context("retention not configured")?;
    let (request, origin) = shared.store.retention_request(
        set,
        index,
        update,
        value,
        wire::Submission {
            stage: wire::Stage::Enqueue,
            kind,
            dispatch: None,
        },
    )?;
    let proof: wire::AnswerProof = shared.telegram.question_retention(&request).await?;
    proof.validate(
        &request,
        &issuer,
        &origin.origin_sha256,
        chrono::Utc::now().timestamp_millis(),
    )?;
    proof.validate_source(
        set,
        index,
        value,
        &shared.store.incoming_question_payload(update)?,
    )?;
    if !shared.store.retention_chain_current(&origin, &proof)? {
        bail!("native question retention chain unavailable");
    }
    shared.store.save_retention_answer(update, set, &proof)?;
    Ok(())
}

/// Returning an error here means no provider write was begun. The qualified shim
/// performs its separate durable provider claim and authority recheck at stdin.
pub(super) async fn before_write(
    shared: &AppShared,
    key: SessionKey,
    local_turn: i64,
    thread: &str,
    kind: wire::DispatchKind,
    update: Option<i64>,
    request_id: Option<&NativeRequestId>,
) -> Result<()> {
    let Some(issuer) = shared.config.telegram.retention_issuer()? else {
        return Ok(());
    };
    // Recover a previously applied edge through readback confirmation, never replay a turn.
    let current = shared.store.retention_session(key)?;
    if current.thread.as_deref() != Some(thread) {
        bail!("provider target differs from native binding");
    }
    if let Some((id, prepared)) = shared.store.pending_retention_binding(key)? {
        confirm(&shared.store, &shared.telegram, &issuer, id, &prepared).await?;
    }
    let updates = if let Some(id) = request_id {
        shared.store.retention_updates_for_request(local_turn, id)?
    } else {
        update.into_iter().collect()
    };
    for update in updates {
        let Some(prior) = shared.store.retention_answer(update)? else {
            // Legacy acceptance never inherits another answer's retained alias.
            if let Some(origin) = shared.store.question_set_for_answer(update)? {
                if !shared.store.question_scope_current(&origin)? {
                    bail!("retained dispatch requires its own fresh schema-3 grant");
                }
            }
            continue;
        };
        let set = shared
            .store
            .question_set(&prior.request_key)?
            .context("retained question origin missing")?;
        let index = set
            .items
            .iter()
            .position(|q| q.id == prior.question_id)
            .context("retained question item missing")?;
        let value = shared
            .store
            .retention_answer_value(update)?
            .context("retained native answer receipt missing")?;
        let (request, origin) = shared.store.retention_request(
            &set,
            index,
            update,
            &value,
            wire::Submission {
                stage: wire::Stage::ProviderWrite,
                kind,
                dispatch: Some(wire::Dispatch {
                    local_turn_id: local_turn,
                    expected_target_thread: thread.into(),
                }),
            },
        )?;
        let proof: wire::AnswerProof = shared.telegram.question_retention(&request).await?;
        proof.validate(
            &request,
            &issuer,
            &origin.origin_sha256,
            chrono::Utc::now().timestamp_millis(),
        )?;
        proof.validate_source(
            &set,
            index,
            &value,
            &shared.store.incoming_question_payload(update)?,
        )?;
        let observed = shared.store.retention_session(key)?;
        if observed.binding_epoch != request.current_binding_epoch
            || observed.manual_generation != request.manual_generation
            || observed.thread.as_deref() != Some(request.current_thread.as_str())
            || observed.force_fresh
        {
            bail!("retained current native tuple changed before write");
        }
        if proof.grant_id != prior.grant_id
            || proof.answer_source != prior.answer_source
            || !shared.store.retention_chain_current(&origin, &proof)?
            || !shared.store.question_late_or_live_authorized(
                &set,
                local_turn,
                request_id.is_some(),
            )?
        {
            bail!("retained question dispatch authority changed");
        }
    }
    Ok(())
}
