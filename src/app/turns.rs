use super::presentation::{approval_waiting_text, request_telegram_approval};
use super::support::{is_message_not_modified, session_title_is_present, telegram_retry_after};
use super::*;
use std::path::{Path, PathBuf};
use std::time::Duration;
use uuid::Uuid;

pub(super) async fn process_turn(
    shared: Arc<AppShared>,
    cancel_slot: Arc<StdMutex<Option<CancellationToken>>>,
    steer_slot: Arc<StdMutex<Option<ActiveTurnSteerHandle>>>,
    queued: QueuedTurn,
) -> Result<()> {
    let authority_owner = shared.store.input_authority_owner(
        queued.update_id,
        queued.request.session_key,
        queued.request.from_user_id,
    )?;
    let session = shared.store.ensure_session(
        queued.request.session_key,
        authority_owner,
        &shared.session_defaults,
    )?;
    if let Some(token) = &queued.question_origin {
        let origin = shared
            .store
            .question_set(token)?
            .context("late question origin missing")?;
        let state = if shared.config.telegram.question_retention_v1 {
            shared
                .store
                .question_late_state_with_retention(&origin, true)?
        } else {
            shared.store.question_late_state(&origin)?
        };
        if !state.0 {
            bail!("late question dispatch held: binding, stop or uncertainty");
        }
    }
    let private_output = crate::telegram::scoped_private_output();
    let private_shared = private_output.is_some();
    let (mut session, private_peer) = if let Some(output) = private_output {
        let source_key = shared
            .store
            .private_source_key(&output.input.link_id, session.id)?;
        let mut session = session;
        let private_peer = source_key != session.key;
        if private_peer {
            let source = shared
                .store
                .get_session(source_key)?
                .context("private source session missing")?;
            anyhow::ensure!(
                source.cwd == session.cwd && source.codex_thread_id == session.codex_thread_id,
                "private source binding differs"
            );
            // Use the effective source profile even for links created by an earlier build.
            // The local session ID and key still identify the requester and output address.
            session.model = source.model;
            session.reasoning_effort = source.reasoning_effort;
            session.session_prompt = source.session_prompt;
            session.sandbox_mode = source.sandbox_mode;
            session.approval_policy = source.approval_policy;
            session.search_mode = source.search_mode;
            session.add_dirs = source.add_dirs;
            session.service_tier = source.service_tier;
            session.collaboration_mode = source.collaboration_mode;
        }
        (session, private_peer)
    } else {
        (
            resolve_session_codex_binding_from_history(&shared, session)?,
            false,
        )
    };
    let withdrawal = shared.store.owner_stop_note(session.id)?;
    if !shared.config.telegram.dialog_control_v1 && queued.review_settings_guard.is_none() {
        shared.store.set_session_busy(session.key, true)?;
    }
    let turn_id = if let Some(guard) = &queued.review_settings_guard {
        anyhow::ensure!(
            shared.config.telegram.dialog_control_v1 && shared.config.telegram.trusted_broker,
            "sealed review capability disabled"
        );
        shared.store.start_guarded_turn_with_settings(
            &mut session,
            &queued.request,
            None,
            Some((
                guard,
                queued.update_id.context("sealed review ingress missing")?,
            )),
        )?
    } else if shared.config.telegram.dialog_control_v1 {
        let parent = queued
            .question_origin
            .as_ref()
            .map(|token| {
                shared
                    .store
                    .question_set(token)?
                    .map(|set| set.local_turn)
                    .context("question origin missing")
            })
            .transpose()?;
        shared
            .store
            .start_turn_with_settings(&mut session, &queued.request, parent)?
    } else {
        shared
            .store
            .record_turn_started(session.id, &queued.request)?
    };
    if let Some(update_id) = queued.update_id {
        if queued.review_settings_guard.is_none() {
            shared.store.link_update_turn(update_id, turn_id)?;
        }
        shared.store.link_group_turn_authority(update_id, turn_id)?;
        if queued.question_origin.is_some() {
            shared.store.link_saved_question_answers(update_id)?;
        }
    }
    let turn_workspace = match prepare_turn_workspace(&session, turn_id) {
        Ok(workspace) => workspace,
        Err(error) => {
            finish_pre_codex_turn_failure(&shared, &session, turn_id, &error)?;
            return Err(error);
        }
    };
    let archive_dir = session
        .cwd
        .join(".telecodex")
        .join("outputs")
        .join(format!("{turn_id}-{}", Uuid::now_v7()));
    if let Err(error) = shared
        .store
        .register_output(turn_id, session.id, &archive_dir)
    {
        finish_pre_codex_turn_failure(&shared, &session, turn_id, &error)?;
        return finish_turn_cleanup(
            &queued.request.attachments,
            &turn_workspace.root,
            Err(error),
        );
    }

    shared
        .store
        .register_output_source(turn_id, &turn_workspace.root)?;
    let cancel = CancellationToken::new();
    *cancel_slot.lock().expect("cancel mutex poisoned") = Some(cancel.clone());
    let mut chat_action_task = if shared.config.telegram.activity_indicator {
        None
    } else {
        Some(spawn_chat_action_task(
            shared.telegram.clone(),
            session.key.chat_id,
            Some(session.key.thread_id).filter(|value| *value != 0),
            cancel.clone(),
        ))
    };
    let limits_inline = if private_peer {
        None
    } else {
        cached_limits_for_turn(&shared, || {
            find_latest_limits_snapshot(&default_codex_home())
        })
        .and_then(|snapshot| format_limits_inline(&snapshot))
    };
    let turn_banner = turn_start_banner(limits_inline, &session);
    let thinking_text = "⏳";
    let placeholder_text = render_placeholder_html(thinking_text, turn_banner.as_deref());
    let thread_id = Some(session.key.thread_id).filter(|value| *value != 0);
    let draft_id = turn_id;
    let sink = if shared.config.telegram.activity_indicator
        || !shared.config.telegram.show_unfinished_messages
    {
        Arc::new(Mutex::new(LiveTurnSink::new_preview(
            shared.clone(),
            &session,
            turn_banner,
            None,
        )))
    } else if shared.config.telegram.use_message_drafts && queued.chat_kind == "private" {
        match shared
            .telegram
            .send_message_draft(SendMessageDraft::html(
                session.key.chat_id,
                thread_id,
                draft_id,
                placeholder_text.clone(),
            ))
            .await
        {
            Ok(_) => Arc::new(Mutex::new(LiveTurnSink::new_draft(
                shared.clone(),
                &session,
                turn_banner,
                draft_id,
            ))),
            Err(error) => {
                tracing::debug!(
                    "sendMessageDraft failed, falling back to placeholder message: {error:#}"
                );
                create_preview_sink_or_fail(
                    shared.clone(),
                    cancel_slot.clone(),
                    cancel.clone(),
                    &mut chat_action_task,
                    &queued,
                    &session,
                    turn_id,
                    &turn_workspace,
                    turn_banner,
                    placeholder_text,
                )
                .await?
            }
        }
    } else {
        create_preview_sink_or_fail(
            shared.clone(),
            cancel_slot.clone(),
            cancel.clone(),
            &mut chat_action_task,
            &queued,
            &session,
            turn_id,
            &turn_workspace,
            turn_banner,
            placeholder_text,
        )
        .await?
    };
    sink.lock().await.turn_id = Some(turn_id);
    let _activity_task = if shared.config.telegram.activity_indicator {
        let (activity, task) =
            super::activity::Activity::start(shared.clone(), session.key, turn_id, cancel.clone())
                .await;
        sink.lock().await.activity = Some(activity);
        Some(task)
    } else {
        None
    };
    let mut runtime_request = queued.request.clone();
    enrich_audio_transcripts(&shared, &mut runtime_request, &turn_workspace, &sink).await;
    let mut runtime_request = prepare_runtime_request(&session, &runtime_request, &turn_workspace);
    if let Some(note) = withdrawal {
        runtime_request.runtime_instructions = Some(format!(
            "{}\n\n{}",
            runtime_request.runtime_instructions.unwrap_or_default(),
            note
        ));
    }
    let runtime_request = enrich_runtime_request_with_codex_history(&session, runtime_request);
    let runtime_request =
        enrich_runtime_request_with_context_pressure(&session, runtime_request).await;

    let (steer_tx, steer_rx) = mpsc::unbounded_channel();
    if queued.request.review_mode.is_none() {
        let activity = sink.lock().await.activity.clone();
        *steer_slot.lock().expect("steer mutex poisoned") = Some(ActiveTurnSteerHandle {
            activity,
            turn_id,
            cancel: cancel.clone(),
            sender: steer_tx,
        });
    }

    shared.question_turn_changed.notify_waiters();
    let question_authorized = match &queued.question_origin {
        Some(token) => shared.store.question_set(token)?.is_some_and(|origin| {
            shared
                .store
                .question_late_state_with_retention(
                    &origin,
                    shared.config.telegram.question_retention_v1,
                )
                .is_ok_and(|state| state.0)
        }),
        None => true,
    };
    let catalog_bound = match session.codex_thread_id.as_deref() {
        Some(id) => {
            shared
                .store
                .bot_state_value(&format!("catalog_binding:{}", session.id))?
                .as_deref()
                == Some(id)
        }
        None => false,
    };
    let runner = shared
        .codex
        .clone()
        .with_exact_existing_resume(catalog_bound || private_shared)
        .with_private_revocation(private_peer);
    // A bounded ordered UI consumer owns delivery. Provider notifications never
    // await its HTTP calls or mutex. Authorization/question IO remains awaited.
    let (ui_tx, mut ui_rx) = mpsc::channel::<CodexEvent>(128);
    let ui_sink = sink.clone();
    let ui_shared = shared.clone();
    let ui_task = crate::telegram::spawn_with_private_output(async move {
        while let Some(event) = ui_rx.recv().await {
            let mut current = ui_sink.lock().await;
            if let Err(error) = current.handle_event(event).await {
                current.hold_delivery();
                let _ = ui_shared.store.output_delivery_state(turn_id, "unknown");
                tracing::warn!("output delivery held for turn {turn_id}: {error:#}");
            }
        }
    });
    let run =
        runner
            .run_turn(&session, &runtime_request, cancel.clone(), steer_rx, {
                let shared = shared.clone();
                let approval_cancel = cancel.clone();
                let requester_user_id = authority_owner;
                let group_member_turn=authority_owner!=queued.request.from_user_id;
                let session_key = session.key;
                let question_update_id=queued.update_id;
                let preserve_thread_binding = queued.request.review_mode.is_none();
                let ui_tx=ui_tx.clone();
                move |event| {
                    let ui_tx = ui_tx.clone();
                    let shared = shared.clone();
                    let cancel = approval_cancel.clone();
                    async move {
                        match event {
                            CodexEvent::ProviderTerminal{thread,turn,status}=>{
                                shared.store.output_provider_terminal(turn_id,&thread,&turn,&status)?;
                                if let Err(error)=shared.store.record_owner_stop_terminal(turn_id,&thread,&turn,&status){tracing::warn!("stop terminal journal unavailable: {error:#}");}
                                Ok(CodexEventOutcome::None)
                            }
                            CodexEvent::OutputItem(item)=>{
                                match shared.store.retain_item(turn_id,&item) {
                                    Ok(true)=>{if ui_tx.try_send(CodexEvent::OutputItem(item)).is_err(){let _=shared.store.output_delivery_state(turn_id,"held_queue");}},
                                    Ok(false)=>{},
                                    Err(error)=>{let _=shared.store.output_delivery_state(turn_id,"held_retention");tracing::warn!("output retention held: {error:#}");},
                                }
                                Ok(CodexEventOutcome::None)
                            }
                            CodexEvent::TransportClosed=>{
                                if let Err(error)=shared.store.record_owner_stop_quiesced(turn_id) {
                                    tracing::warn!("stop quiescence journal unavailable: {error:#}");
                                }
                                if private_peer {
                                    shared.store.record_private_quiescence(turn_id)?;
                                }
                                Ok(CodexEventOutcome::None)
                            }
                            CodexEvent::BeforeProviderWrite{kind,thread_id,question_update_id:steer_update,request_id}=>{
                                let update=if kind==crate::question_retention::DispatchKind::Start {question_update_id}else{steer_update};
                                if private_peer && !crate::telegram::private_output_is_current()? {
                                    if kind==crate::question_retention::DispatchKind::Start {
                                        return Err(crate::store::shared_private::RevokedBeforeStart.into());
                                    }
                                    cancel.cancel();
                                    return Ok(CodexEventOutcome::None);
                                }
                                if cancel.is_cancelled() {
                                    if private_peer && kind==crate::question_retention::DispatchKind::Answers {
                                        return Ok(CodexEventOutcome::None);
                                    }
                                    bail!("native turn cancelled before provider write");
                                }
                                super::question_retention::before_write(&shared,session_key,turn_id,&thread_id,kind,update,request_id.as_ref()).await?;
                                if cancel.is_cancelled() {bail!("native turn cancelled before provider write");}
                                Ok(CodexEventOutcome::None)
                            }
                            CodexEvent::ThreadStarted(thread_id) => {
                                if preserve_thread_binding {
                                    super::question_retention::binding(&shared,session_key,requester_user_id,&thread_id).await?;
                                    if super::rename::sync_native_title(&shared, session_key).await.is_err() {
                                        let _ = send_markdown_message(
                                            &shared.telegram,
                                            session_key.chat_id,
                                            Some(session_key.thread_id).filter(|id| *id > 0),
                                            "The saved name could not be confirmed in Codex. Retry /rename with the intended name.",
                                            None,
                                        ).await;
                                    }
                                }
                                let _=ui_tx.try_send(CodexEvent::ThreadStarted(thread_id));
                                Ok(CodexEventOutcome::None)
                            }
                            CodexEvent::ApprovalRequest(request) => {
                                if private_shared {
                                    return Ok(CodexEventOutcome::Approval(CodexApprovalDecision::Decline));
                                }
                                let _=ui_tx.try_send(CodexEvent::RuntimeState(crate::codex::RuntimeState::Waiting));
                                let decision = request_telegram_approval(
                                    shared,
                                    session_key.chat_id,
                                    Some(session_key.thread_id).filter(|value| *value != 0),
                                    requester_user_id,
                                    request,
                                    cancel,
                                )
                                .await?;
                                let _=ui_tx.try_send(CodexEvent::RuntimeState(crate::codex::RuntimeState::Running));
                                Ok(CodexEventOutcome::Approval(decision))
                            }
                            CodexEvent::UserInputRequest {
                                id,
                                request,
                                closed,
                            } => {
                                if group_member_turn { anyhow::bail!("Групповой запрос ответа удержан: ответ должен дать владелец, поддержка member-started question ещё не квалифицирована. Участник не получает полномочий ответа."); }
                                let _=ui_tx.try_send(CodexEvent::UserInputPending(id.clone()));
                                let receiver = questions::begin_dialogue(
                                    shared,
                                    session_key,
                                    turn_id,
                                    requester_user_id,
                                    id,
                                    request,
                                    closed,
                                )
                                .await?;
                                if private_peer && !crate::telegram::private_output_is_current()? {
                                    cancel.cancel();
                                }
                                Ok(CodexEventOutcome::UserInput(receiver))
                            }
                            CodexEvent::UserInputClosed(id) => {
                                let _=ui_tx.try_send(CodexEvent::UserInputAnswered(id.clone()));
                                shared.store.resolve_question_answers(turn_id, &id, false)?;
                                shared.pending_questions_v2.lock().await.retain(|_,p|p.turn!=turn_id || p.request_id!=id);
                                shared.pending_questions.lock().await.retain(|_, p| {
                                    p.local_turn_id != turn_id || p.request_id != id
                                });
                                Ok(CodexEventOutcome::None)
                            }
                            CodexEvent::UserInputAnswered(id) => {
                                let _=ui_tx.try_send(CodexEvent::UserInputAnswered(id.clone()));
                                shared.store.resolve_question_answers(turn_id, &id, true)?;
                                Ok(CodexEventOutcome::None)
                            }
                            CodexEvent::AssistantText(text) if text.len()>1024*1024 => {
                                let _=shared.store.output_delivery_state(turn_id,"held_retention");
                                Ok(CodexEventOutcome::None)
                            }
                            CodexEvent::Progress(mut text) => {
                                if text.len()>4096 {let mut end=4096;while !text.is_char_boundary(end){end-=1;}text.truncate(end);}
                                let _=ui_tx.try_send(CodexEvent::Progress(text));
                                Ok(CodexEventOutcome::None)
                            }
                            other => {
                                if ui_tx.try_send(other).is_err(){let _=shared.store.output_delivery_state(turn_id,"held_queue");}
                                Ok(CodexEventOutcome::None)
                            }
                        }
                    }
                }
            });
    // Building an async future performs no provider IO. Preserve the current
    // question authorization and cancellation gates before polling it.
    let run_result = if !question_authorized {
        drop(run);
        Err(anyhow!(
            "codex turn cancelled: late question authorization changed"
        ))
    } else if cancel.is_cancelled() {
        drop(run);
        Err(anyhow!("codex turn cancelled"))
    } else {
        run.await
    };

    if queued.request.review_mode.is_some() {
        if let Ok(summary) = &run_result {
            if summary.terminal_completed {
                shared
                    .store
                    .output_review_completed(turn_id, summary.codex_thread_id.as_deref())?;
            }
        }
    }
    shared.store.output_execution_ended(turn_id)?;
    drop(ui_tx);
    // Provider already reached its own result; delivery cannot cancel it.
    let retained_files = shared.store.retain_files(turn_id, &turn_workspace.out_dir);
    let _ = ui_task.await;
    shared
        .pending_questions
        .lock()
        .await
        .retain(|_, p| p.local_turn_id != turn_id);

    shared
        .pending_questions_v2
        .lock()
        .await
        .retain(|_, p| p.turn != turn_id);
    *steer_slot.lock().expect("steer mutex poisoned") = None;
    *cancel_slot.lock().expect("cancel mutex poisoned") = None;
    cancel.cancel();
    if let Some(chat_action_task) = chat_action_task.take() {
        let _ = chat_action_task.await;
    }
    sink.lock().await.stop_activity().await;
    let peer_revoked = private_peer && !crate::telegram::private_output_is_current()?;
    if peer_revoked {
        let no_start = run_result
            .as_ref()
            .is_err_and(|e| e.is::<crate::store::shared_private::RevokedBeforeStart>());
        let result = shared
            .store
            .finish_revoked_private_turn(turn_id, &session, no_start);
        shared.question_turn_changed.notify_waiters();
        if retained_files
            .as_ref()
            .is_ok_and(|archive| archive.ensure_linked().is_ok())
        {
            return finish_turn_cleanup(&queued.request.attachments, &turn_workspace.root, result);
        }
        return result;
    }
    let mut final_result = async {
        match run_result {
            Ok(summary) => {
                shared.store.set_session_busy(session.key, false)?;
                if !summary.terminal_completed {
                    shared.store.record_turn_finished(turn_id,"failed",Some(&summary.assistant_text))?;
                    let error=anyhow!("Provider terminal remains unknown; saved output is retained and the task will not be replayed.");
                    shared.store.output_delivery_state(turn_id,"held_provider_unknown")?;
                    finish_failed_turn(&shared.store,turn_id,&sink,"failed",&error,None).await?;
                    return Err(error);
                }
                let sink_for_success = sink.clone();
                let sink_for_failure = sink.clone();
                let result = finalize_foreground_turn(
                    ForegroundTurnSuccess {
                        store: &shared.store,
                        session: &session,
                        turn_id,
                        review_mode: queued.request.review_mode.is_some(),
                        summary: &summary,
                    },
                    || async {
                        anyhow::ensure!(!sink.lock().await.legacy_delivery_held,"legacy output transport is uncertain; no artifact send");
                        let out=retained_files.as_ref().map_err(|error|anyhow!("output archive unavailable: {error:#}"))?;
                        send_generated_artifacts(&shared, &session, turn_id, out).await
                    },
                    || async move { sink_for_success.lock().await.finish(None).await },
                    |message| async move { sink_for_failure.lock().await.finish(Some(message)).await },
                )
                .await;
                if result.is_ok() {
                    notify_turn_completion(&shared, session.key, summary.terminal_completed).await?;
                }
                result
            }
            Err(error) => {
                if shared.store.output_provider_completed(turn_id)? {
                    shared.store.set_session_busy(session.key,false)?;
                    shared.store.record_turn_finished(turn_id,"completed",None)?;
                    shared.store.output_delivery_state(turn_id,"held_transport")?;
                    return Err(error);
                }
                let known_stop=shared.store.owner_stop_state(turn_id)?;
                let status = if known_stop.as_deref()==Some("failed") {"failed"} else if error.to_string().contains("cancelled") {
                    "cancelled"
                } else {
                    "failed"
                };
                shared.store.set_session_busy(session.key, false)?;
                let recovery_note = saved_thread_is_unavailable(&error).then(||
                    "The saved native thread is unavailable. Its binding and your input are preserved. Recover the native context or explicitly clear this topic to start a new context.".to_string());
                finish_failed_turn(&shared.store, turn_id, &sink, status, &error, recovery_note)
                    .await?;
                if status=="cancelled" && known_stop.as_deref()==Some("cancelled") && shared.store.session_is_shared(session.key)? {
                    Ok(())
                } else {Err(error)}
            }
        }
    }
    .await;

    let archive_linked = retained_files
        .as_ref()
        .is_ok_and(|archive| archive.ensure_linked().is_ok());
    if !archive_linked {
        shared
            .store
            .output_delivery_state(turn_id, "held_archive_boundary")?;
        if final_result.is_ok() {
            final_result = Err(anyhow!(
                "output archive boundary unavailable; source retained"
            ));
        }
    }
    if let Err(error) = &final_result {
        shared
            .store
            .record_output_diagnostic(turn_id, &format!("{error:#}"))?;
    }
    shared
        .store
        .finish_output_delivery(turn_id, final_result.is_ok())?;
    shared.question_turn_changed.notify_waiters();
    if !archive_linked {
        // Storage failures preserve the source workspace for diagnosis/recovery.
        // No artifact IO or automatic replay is authorized from this fallback.
        tracing::warn!("output archive failed; preserving source workspace for turn {turn_id}");
        final_result
    } else {
        finish_turn_cleanup(
            &queued.request.attachments,
            &turn_workspace.root,
            final_result,
        )
    }
}

#[allow(clippy::too_many_arguments)]
async fn create_preview_sink_or_fail(
    shared: Arc<AppShared>,
    cancel_slot: Arc<StdMutex<Option<CancellationToken>>>,
    cancel: CancellationToken,
    chat_action_task: &mut Option<tokio::task::JoinHandle<()>>,
    queued: &QueuedTurn,
    session: &crate::models::SessionRecord,
    turn_id: i64,
    turn_workspace: &TurnWorkspace,
    turn_banner: Option<String>,
    placeholder_text: String,
) -> Result<Arc<Mutex<LiveTurnSink>>> {
    let placeholder = match shared
        .telegram
        .send_message(SendMessage::html(
            session.key.chat_id,
            Some(session.key.thread_id).filter(|value| *value != 0),
            placeholder_text,
        ))
        .await
        .context("failed to create placeholder message")
    {
        Ok(placeholder) => placeholder,
        Err(error) => {
            *cancel_slot.lock().expect("cancel mutex poisoned") = None;
            cancel.cancel();
            if let Some(chat_action_task) = chat_action_task.take() {
                let _ = chat_action_task.await;
            }
            if let Some(retry_after) = telegram_retry_after(&error) {
                notify_pre_codex_rate_limit(
                    shared.clone(),
                    session.key,
                    turn_id,
                    retry_after,
                    queued.request.attachments.is_empty(),
                );
            }
            finish_pre_codex_turn_failure(&shared, session, turn_id, &error)?;
            return finish_turn_cleanup(
                &queued.request.attachments,
                &turn_workspace.root,
                Err(error),
            );
        }
    };

    Ok(Arc::new(Mutex::new(LiveTurnSink::new_preview(
        shared,
        session,
        turn_banner,
        Some(TelegramMessageRef {
            chat_id: session.key.chat_id,
            message_id: placeholder.message_id,
        }),
    ))))
}

fn cleanup_paths(attachments: &[LocalAttachment], turn_root: &Path) {
    for path in attachments.iter().map(|attachment| &attachment.path) {
        if let Err(error) = crate::delivery::files::remove_file(path) {
            tracing::warn!(
                "failed to remove temp attachment {}: {error}",
                path.display()
            );
        }
    }
    if let Err(error) = crate::delivery::files::remove_tree(turn_root) {
        tracing::warn!(
            "failed to remove turn workspace {}: {error}",
            turn_root.display()
        );
    }
}

pub(super) fn finish_turn_cleanup<T>(
    attachments: &[LocalAttachment],
    turn_root: &Path,
    result: Result<T>,
) -> Result<T> {
    cleanup_paths(attachments, turn_root);
    result
}

pub(super) struct ForegroundTurnSuccess<'a> {
    pub(super) store: &'a Store,
    pub(super) session: &'a crate::models::SessionRecord,
    pub(super) turn_id: i64,
    pub(super) review_mode: bool,
    pub(super) summary: &'a crate::codex::RunSummary,
}

pub(super) async fn finalize_foreground_turn<
    SendArtifacts,
    SendArtifactsFut,
    FinishSuccess,
    FinishSuccessFut,
    FinishFailure,
    FinishFailureFut,
>(
    context: ForegroundTurnSuccess<'_>,
    send_artifacts: SendArtifacts,
    finish_success: FinishSuccess,
    finish_failure: FinishFailure,
) -> Result<()>
where
    SendArtifacts: FnOnce() -> SendArtifactsFut,
    SendArtifactsFut: std::future::Future<Output = Result<()>>,
    FinishSuccess: FnOnce() -> FinishSuccessFut,
    FinishSuccessFut: std::future::Future<Output = Result<()>>,
    FinishFailure: FnOnce(String) -> FinishFailureFut,
    FinishFailureFut: std::future::Future<Output = Result<()>>,
{
    let success_result = async {
        if !context.review_mode {
            if let Some(thread_id) = context.summary.codex_thread_id.as_deref() {
                context
                    .store
                    .set_session_codex_thread(context.session.key, thread_id)?;
            }
        }
        context
            .store
            .set_last_assistant_text(context.session.key, Some(&context.summary.assistant_text))?;
        context.store.record_turn_finished(
            context.turn_id,
            if context.summary.terminal_completed {
                "completed"
            } else {
                "failed"
            },
            Some(&context.summary.assistant_text),
        )?;
        send_artifacts()
            .await
            .context("failed to deliver generated artifacts")?;
        finish_success()
            .await
            .context("failed to finalize Telegram turn message")?;
        context
            .store
            .output_delivery_state(context.turn_id, "known")?;
        anyhow::ensure!(
            context.summary.terminal_completed,
            "provider terminal remains unknown; output retained without replay"
        );
        Ok(())
    }
    .await;

    if let Err(error) = success_result {
        context
            .store
            .output_delivery_state(context.turn_id, "unknown")?;
        // Do not reflush pending output after an ambiguous publication.
        drop(finish_failure);
        return Err(error);
    }

    Ok(())
}

async fn finish_failed_turn(
    store: &Store,
    turn_id: i64,
    sink: &Arc<Mutex<LiveTurnSink>>,
    status: &str,
    error: &anyhow::Error,
    recovery_note: Option<String>,
) -> Result<()> {
    tracing::warn!("provider execution held for turn {turn_id}: {error:#}");
    store.record_output_diagnostic(turn_id, &format!("{error:#}"))?;
    store.record_turn_finished(turn_id, status, None)?;
    let stop_state = store.owner_stop_state(turn_id)?;
    let mut message = match stop_state.as_deref() {
        Some("cancelled")=>"⏹ Текущая задача отменена. Можно отправить новый промпт в этом же диалоге. История сохранена; отмена не откатывает уже выполненные действия.".to_string(),
        Some("unknown")=>"❔ Остановка текущей задачи запрошена, но подтверждение отмены не получено. Автоматического повтора не будет; нужна сверка /status.".to_string(),
        _=>crate::codex::user_failure_message(error).to_string(),
    };
    if let Some(note) = recovery_note {
        message.push_str("\n\n");
        message.push_str(&note);
    }
    sink.lock().await.finish(Some(message)).await?;
    Ok(())
}

fn finish_pre_codex_turn_failure(
    shared: &Arc<AppShared>,
    session: &crate::models::SessionRecord,
    turn_id: i64,
    error: &anyhow::Error,
) -> Result<()> {
    shared.store.set_session_busy(session.key, false)?;
    let assistant_text = if let Some(retry_after) = telegram_retry_after(error) {
        format!(
            "Telegram rate limit prevented this turn from starting. Retry after {retry_after}s."
        )
    } else {
        format!("Turn failed before Codex started: {error:#}")
    };
    shared
        .store
        .record_turn_finished(turn_id, "failed", Some(&assistant_text))?;
    Ok(())
}

fn notify_pre_codex_rate_limit(
    shared: Arc<AppShared>,
    session_key: SessionKey,
    turn_id: i64,
    retry_after: u64,
    can_retry: bool,
) {
    if crate::telegram::scoped_private_output().is_some() {
        // A later generic retry button would not have a qualified initiating turn.
        return;
    }
    tokio::spawn(async move {
        let mut wait_seconds = retry_after.saturating_add(1);
        for attempt in 0..3 {
            sleep(Duration::from_secs(wait_seconds)).await;
            let mut request = SendMessage::html(
                session_key.chat_id,
                Some(session_key.thread_id).filter(|value| *value != 0),
                render_pre_codex_rate_limit_notice(turn_id, retry_after, can_retry),
            );
            if can_retry {
                request.reply_markup = Some(rate_limit_retry_keyboard(turn_id));
            }
            match shared.telegram.send_message(request).await {
                Ok(_) => return,
                Err(error) => {
                    if let Some(next_retry_after) = telegram_retry_after(&error) {
                        wait_seconds = next_retry_after.saturating_add(1);
                        tracing::warn!(
                            "Telegram still rate-limited retry notice for turn {turn_id}; attempt {} retry after {next_retry_after}s",
                            attempt + 1
                        );
                        continue;
                    }
                    tracing::warn!(
                        "failed to send Telegram rate-limit retry notice for turn {turn_id}: {error:#}"
                    );
                    return;
                }
            }
        }
    });
}

fn render_pre_codex_rate_limit_notice(turn_id: i64, retry_after: u64, can_retry: bool) -> String {
    let retry_line = if can_retry {
        "I waited for the recommended backoff. Use Retry to send the same prompt again."
    } else {
        "I waited for the recommended backoff. Send the request again manually because attachments cannot be retried."
    };
    format!(
        "Telegram rate limit hit before Codex could start turn <code>{turn_id}</code>.\n\
         Telegram asked to retry after <code>{retry_after}s</code>.\n\n{retry_line}"
    )
}

pub(super) fn rate_limit_retry_keyboard(turn_id: i64) -> InlineKeyboardMarkup {
    InlineKeyboardMarkup {
        inline_keyboard: vec![vec![InlineKeyboardButton {
            text: "Retry".to_string(),
            callback_data: Some(format!("cmd:/retry {turn_id}")),
            url: None,
        }]],
    }
}

async fn notify_turn_completion(
    shared: &Arc<AppShared>,
    session_key: SessionKey,
    confirmed_completed: bool,
) -> Result<()> {
    let Some(text) = turn_completion_notification_text(
        &shared.config.telegram.completion_notify_usernames,
        shared.config.telegram.trusted_broker && shared.config.telegram.activity_send_v1,
        confirmed_completed,
    ) else {
        return Ok(());
    };
    let result = shared
        .telegram
        .send_message(SendMessage::html(
            session_key.chat_id,
            Some(session_key.thread_id).filter(|value| *value != 0),
            html_escape::encode_safe(&text).to_string(),
        ))
        .await;
    if let Err(error) = result {
        tracing::warn!("failed to send turn completion notification: {error:#}");
        if shared.store.session_is_shared(session_key)? {
            return Err(error);
        }
    }
    Ok(())
}

pub(super) fn turn_completion_notification_text(
    usernames: &[String],
    broker_ui: bool,
    confirmed_completed: bool,
) -> Option<String> {
    if broker_ui {
        return confirmed_completed.then(|| "✅ Работа завершена".to_string());
    }
    if usernames.is_empty() {
        return None;
    }
    Some(format!("Готово, {} fyi ✅", usernames.join(" ")))
}

pub(super) fn saved_thread_is_unavailable(error: &anyhow::Error) -> bool {
    let pretty = format!("{error:#}").to_ascii_lowercase();
    let display = error.to_string().to_ascii_lowercase();
    let matches = |text: &str| {
        text.contains("no rollout found for thread id")
            || (text.contains("rollout")
                && text.contains("thread id")
                && text.contains("code -32600"))
    };
    matches(&pretty) || matches(&display)
}

struct LiveTurnSink {
    activity: Option<super::activity::ActivityHandle>,
    activity_waiting: std::collections::HashSet<String>,
    shared: Arc<AppShared>,
    session_key: SessionKey,
    messages: Vec<TelegramMessageRef>,
    draft_id: Option<i64>,
    limits_inline: Option<String>,
    pending_text: String,
    turn_id: Option<i64>,
    output_item: Option<crate::delivery::OutputItem>,
    delivery_held: bool,
    legacy_delivery_held: bool,
    acknowledged_chunks: std::collections::HashSet<usize>,
    has_assistant_text: bool,
    message_committed: bool,
    last_flushed_text: String,
    last_flush_at: Instant,
    edit_backoff_until: Option<Instant>,
}

impl LiveTurnSink {
    fn new_preview(
        shared: Arc<AppShared>,
        session: &crate::models::SessionRecord,
        limits_inline: Option<String>,
        placeholder: Option<TelegramMessageRef>,
    ) -> Self {
        let pending_text = if placeholder.is_some() {
            "⏳".to_string()
        } else {
            String::new()
        };
        Self {
            turn_id: None,
            output_item: None,
            delivery_held: false,
            legacy_delivery_held: false,
            acknowledged_chunks: Default::default(),
            activity: None,
            activity_waiting: Default::default(),
            shared,
            session_key: session.key,
            messages: placeholder.into_iter().collect(),
            draft_id: None,
            limits_inline,
            pending_text,
            has_assistant_text: false,
            message_committed: false,
            last_flushed_text: String::new(),
            last_flush_at: Instant::now() - Duration::from_secs(60),
            edit_backoff_until: None,
        }
    }

    fn new_draft(
        shared: Arc<AppShared>,
        session: &crate::models::SessionRecord,
        limits_inline: Option<String>,
        draft_id: i64,
    ) -> Self {
        Self {
            turn_id: None,
            output_item: None,
            delivery_held: false,
            legacy_delivery_held: false,
            acknowledged_chunks: Default::default(),
            activity: None,
            activity_waiting: Default::default(),
            shared,
            session_key: session.key,
            messages: Vec::new(),
            draft_id: Some(draft_id),
            limits_inline,
            pending_text: "⏳".to_string(),
            has_assistant_text: false,
            message_committed: false,
            last_flushed_text: String::new(),
            last_flush_at: Instant::now() - Duration::from_secs(60),
            edit_backoff_until: None,
        }
    }

    async fn activity_phase(&mut self, phase: super::activity::Phase) {
        if let Some(activity) = &self.activity {
            let phase =
                if phase == super::activity::Phase::Running && !self.activity_waiting.is_empty() {
                    super::activity::Phase::Waiting
                } else {
                    phase
                };
            activity.phase(phase);
        }
    }

    async fn activity_answered(&mut self, id: &NativeRequestId) {
        self.activity_waiting.remove(&format!("{id:?}"));
        self.activity_phase(super::activity::Phase::Running).await;
    }

    async fn stop_activity(&mut self) {
        if let Some(activity) = &self.activity {
            activity.stop().await;
        }
    }

    async fn handle_event(&mut self, event: CodexEvent) -> Result<()> {
        let event = if let CodexEvent::OutputItem(item) = event {
            if self.output_item.is_some() {
                self.messages.clear();
                self.last_flushed_text.clear();
            }
            self.message_committed = false;
            self.acknowledged_chunks.clear();
            // Legacy unknown is still a whole transport fence; typed operations
            // isolate a new item without authorizing any retry of the old one.
            if self.shared.config.telegram.delivery_v1 && !self.legacy_delivery_held {
                self.delivery_held = false;
            }
            let event = if item.phase == "commentary" {
                CodexEvent::CommentaryCompleted(item.text.clone())
            } else {
                CodexEvent::FinalAnswerCompleted(item.text.clone())
            };
            self.output_item = Some(item);
            event
        } else {
            event
        };
        let final_completed = matches!(&event, CodexEvent::FinalAnswerCompleted(_));
        if matches!(&event, CodexEvent::FinalAnswerCompleted(_)) {
            if let Some(activity) = &self.activity {
                activity.suspend_for_final().await;
            }
        }
        match event {
            CodexEvent::OutputItem(_) => unreachable!(),
            CodexEvent::ProviderTerminal { .. } | CodexEvent::TransportClosed => return Ok(()),
            CodexEvent::TurnEnded => {
                self.stop_activity().await;
                return Ok(());
            }
            CodexEvent::CommentaryPublished => {
                if let Some(activity) = &self.activity {
                    activity.published_ui();
                }
                return Ok(());
            }
            CodexEvent::QualifiedWork => {
                self.activity_phase(super::activity::Phase::Running).await;
                if let Some(activity) = &self.activity {
                    activity.qualified_work();
                }
                return Ok(());
            }
            CodexEvent::RuntimeState(state) => {
                use super::activity::Phase;
                use crate::codex::RuntimeState;
                self.activity_phase(match state {
                    RuntimeState::Running => Phase::Running,
                    RuntimeState::Waiting => Phase::Waiting,
                    RuntimeState::Paused => Phase::Paused,
                    RuntimeState::Unknown => Phase::Unknown,
                })
                .await;
                return Ok(());
            }
            CodexEvent::FinalAnswerStarted => {
                if let Some(activity) = &self.activity {
                    activity.begin_final();
                }
                return Ok(());
            }
            CodexEvent::AssistantText(ref text)
            | CodexEvent::CommentaryCompleted(ref text)
            | CodexEvent::FinalAnswerCompleted(ref text)
                if text.trim().is_empty() =>
            {
                // Empty native items are lifecycle events, not Telegram messages.
                // Do not erase a draft or mutate an already published answer.
                return Ok(());
            }
            CodexEvent::Progress(text) => {
                if self.activity.is_some() {
                    return Ok(());
                }
                if self.shared.config.telegram.show_unfinished_messages && !self.has_assistant_text
                {
                    self.pending_text = progress_status_text(&text);
                }
            }
            CodexEvent::AssistantText(text) => {
                self.begin_next_message();
                self.pending_text = text;
                self.has_assistant_text = true;
                // With unknown item phase, wait for the completed boundary rather
                // than publishing a possible final delta above a live indicator.
                // Activity stays visible while final deltas are composed. Publish only
                // at the completed item boundary, after confirmed cosmetic cleanup.
                return Ok(());
            }
            CodexEvent::CommentaryCompleted(text) | CodexEvent::FinalAnswerCompleted(text) => {
                self.begin_next_message();
                self.pending_text = text;
                self.has_assistant_text = true;
                self.flush(true).await?;
                // Only an acknowledged permanent publication may freeze this message.
                if self.last_flushed_text != self.pending_text {
                    anyhow::bail!("completed assistant publication was deferred by Telegram");
                }
                self.message_committed = true;
                if final_completed {
                    if let Some(activity) = &self.activity {
                        activity.final_published();
                    }
                }
                if self.activity.is_some() {
                    let _ = self.shared.store.activity_dirty(self.session_key);
                }
                return Ok(());
            }
            CodexEvent::ThreadStarted(thread_id) => {
                tracing::debug!("codex thread started: {thread_id}");
            }
            CodexEvent::UserInputPending(ref id) => {
                self.activity_waiting.insert(format!("{id:?}"));
                self.activity_phase(super::activity::Phase::Waiting).await;
                return Ok(());
            }
            CodexEvent::UserInputClosed(ref id) | CodexEvent::UserInputAnswered(ref id) => {
                self.activity_answered(id).await;
                return Ok(());
            }
            CodexEvent::BeforeProviderWrite { .. } | CodexEvent::UserInputRequest { .. } => {}
            CodexEvent::ApprovalRequest(request) => {
                if self.shared.config.telegram.show_unfinished_messages && !self.has_assistant_text
                {
                    self.pending_text = approval_waiting_text(request.kind);
                }
            }
        }
        self.flush(false).await
    }

    async fn set_progress(&mut self, text: impl Into<String>) -> Result<()> {
        if self.activity.is_some() {
            return Ok(());
        }
        if self.shared.config.telegram.show_unfinished_messages && !self.has_assistant_text {
            self.pending_text = progress_status_text(&text.into());
            self.flush(false).await?;
        }
        Ok(())
    }

    async fn finish(&mut self, final_error: Option<String>) -> Result<()> {
        self.stop_activity().await;
        anyhow::ensure!(
            !self.delivery_held,
            "output delivery is uncertain; no finish reflush"
        );
        if let Some(final_error) = final_error {
            // Failure UI is a new service message, never pending model output.
            self.messages.clear();
            self.last_flushed_text.clear();
            self.message_committed = false;
            self.output_item = None;
            self.pending_text = final_error;
        } else if self.message_committed {
            return Ok(());
        }
        self.flush(true).await?;
        self.message_committed = self.last_flushed_text == self.pending_text;
        Ok(())
    }

    fn begin_next_message(&mut self) {
        if self.message_committed {
            // References to committed messages must never be reused for another item.
            self.messages.clear();
            self.last_flushed_text.clear();
            self.message_committed = false;
        }
    }

    async fn flush(&mut self, force: bool) -> Result<()> {
        if !force {
            return self.flush_once(false).await.map(|_| ());
        }
        tokio::time::timeout(Duration::from_secs(60), async {
            for _ in 0..3 {
                if let Some(until) = self.edit_backoff_until {
                    tokio::time::sleep_until(until.into()).await;
                }
                if self.flush_once(true).await? {
                    return Ok(());
                }
            }
            bail!("Telegram final delivery remained rate-limited after three attempts")
        })
        .await
        .context("Telegram final delivery timed out after 60 seconds")?
    }

    async fn flush_once(&mut self, force: bool) -> Result<bool> {
        anyhow::ensure!(
            !self.delivery_held,
            "output delivery is uncertain; no resubmit"
        );
        if (!force && !self.shared.config.telegram.show_unfinished_messages)
            || self.pending_text.trim().is_empty()
        {
            return Ok(true);
        }
        if self.message_committed {
            return Ok(true);
        }
        if self
            .edit_backoff_until
            .is_some_and(|until| until <= Instant::now())
        {
            self.edit_backoff_until = None;
        }
        if self
            .edit_backoff_until
            .is_some_and(|until| until > Instant::now())
        {
            return Ok(false);
        }
        let visible_text = self.visible_text(force);
        let min_flush_interval = self.min_flush_interval();
        if !force
            && self.last_flushed_text == visible_text
            && self.last_flush_at.elapsed() < min_flush_interval
        {
            return Ok(true);
        }
        if !force && self.last_flush_at.elapsed() < min_flush_interval {
            return Ok(true);
        }

        if self.draft_id.is_some() && !force {
            return self.flush_draft(&visible_text).await.map(|_| true);
        }

        let mut chunks = render_markdown_chunks(&visible_text, self.shared.config.max_text_chunk);
        if !force {
            chunks.truncate(1);
        }
        for (idx, rendered) in chunks.iter().enumerate() {
            if self.output_item.is_some() && self.acknowledged_chunks.contains(&idx) {
                continue;
            }
            let chunk = &rendered.plain;
            let html = rendered.html.clone();
            if let Some(existing) = self.messages.get(idx).cloned() {
                if !self.edit_message(existing, chunk, &html, idx).await? {
                    return Ok(false);
                }
            } else {
                let request = SendMessage::html(
                    self.session_key.chat_id,
                    Some(self.session_key.thread_id).filter(|value| *value != 0),
                    html.clone(),
                );
                let result = self
                    .output_request("sendMessage", &serde_json::to_value(request)?, idx)
                    .await;
                let message = match result {
                    Ok(message) => message,
                    Err(error) if self.defer_after_retry_after(&error, "telegram send chunk") => {
                        return Ok(false);
                    }
                    Err(error) => {
                        self.hold_delivery();
                        return Err(error);
                    }
                };
                let reference = TelegramMessageRef {
                    chat_id: self.session_key.chat_id,
                    message_id: message.message_id,
                };
                self.messages.push(reference);
            }
            if self.output_item.is_some() {
                self.acknowledged_chunks.insert(idx);
            }
        }

        self.last_flushed_text = visible_text;
        self.last_flush_at = Instant::now();
        Ok(true)
    }

    fn min_flush_interval(&self) -> Duration {
        let configured = Duration::from_millis(self.shared.config.edit_debounce_ms);
        configured.max(crate::telegram::outbound_interval_for_chat(
            self.session_key.chat_id,
        ))
    }

    async fn flush_draft(&mut self, visible_text: &str) -> Result<()> {
        let Some(draft_id) = self.draft_id else {
            return Ok(());
        };
        let Some(rendered) =
            render_markdown_chunks(visible_text, self.shared.config.max_text_chunk)
                .into_iter()
                .next()
        else {
            return Ok(());
        };
        let html = rendered.html;
        match self
            .shared
            .telegram
            .send_message_draft(SendMessageDraft::html(
                self.session_key.chat_id,
                Some(self.session_key.thread_id).filter(|value| *value != 0),
                draft_id,
                html,
            ))
            .await
        {
            Ok(_) => {
                self.last_flushed_text = visible_text.to_string();
                self.last_flush_at = Instant::now();
            }
            Err(error) if self.defer_after_retry_after(&error, "telegram draft update") => {}
            Err(error) => {
                tracing::debug!("sendMessageDraft update failed: {error:#}");
                self.last_flushed_text = visible_text.to_string();
                self.last_flush_at = Instant::now();
            }
        }
        Ok(())
    }

    fn visible_text(&self, force: bool) -> String {
        if force {
            return self.pending_text.clone();
        }
        match self.limits_inline.as_deref() {
            Some(limits_inline) if !limits_inline.is_empty() => {
                format!("{limits_inline}\n{}", self.pending_text)
            }
            _ => self.pending_text.clone(),
        }
    }

    async fn edit_message(
        &mut self,
        reference: TelegramMessageRef,
        raw_text: &str,
        html: &str,
        chunk: usize,
    ) -> Result<bool> {
        let request =
            EditMessageText::html(reference.chat_id, reference.message_id, html.to_string());
        let result = self
            .output_request("editMessageText", &serde_json::to_value(request)?, chunk)
            .await;
        match result {
            Ok(_) => Ok(true),
            Err(error) => {
                if is_message_not_modified(&error) {
                    return Ok(true);
                }
                if self.defer_after_retry_after(&error, "telegram edit") {
                    return Ok(false);
                }
                let _ = raw_text;
                self.hold_delivery();
                Err(error)
            }
        }
    }

    fn hold_delivery(&mut self) {
        self.delivery_held = true;
        if self.output_item.is_none() || !self.shared.config.telegram.delivery_v1 {
            self.legacy_delivery_held = true;
        }
    }

    async fn output_request(
        &self,
        method: &str,
        public: &serde_json::Value,
        chunk: usize,
    ) -> Result<crate::telegram::Message> {
        if let (Some(turn), Some(item)) = (self.turn_id, self.output_item.as_ref()) {
            match self.shared.store.begin_output_operation(
                turn,
                self.session_key,
                item,
                chunk,
                method,
                public,
            )? {
                crate::delivery::Operation::Known(message) => Ok(*message),
                crate::delivery::Operation::Held => {
                    Err(anyhow!("output operation is uncertain; no resubmit"))
                }
                crate::delivery::Operation::Send(proof) => {
                    let result = self
                        .shared
                        .telegram
                        .deliver_output(&proof, public, self.shared.config.telegram.delivery_v1)
                        .await;
                    if result
                        .as_ref()
                        .err()
                        .is_some_and(|error| telegram_retry_after(error).is_some())
                    {
                        self.shared.store.reject_output_operation(&proof)?;
                    } else {
                        self.shared
                            .store
                            .finish_output_operation(&proof, result.as_ref().ok())?;
                    }
                    result
                }
            }
        } else {
            self.shared
                .telegram
                .unqualified_output(method, self.session_key.chat_id, public)
                .await
        }
    }

    fn defer_after_retry_after(&mut self, error: &anyhow::Error, label: &str) -> bool {
        let Some(retry_after) = telegram_retry_after(error) else {
            return false;
        };
        // Longer server backoffs exceed final delivery's deadline. Bounding the
        // instant also prevents a malformed retry_after from overflowing it.
        let until = Instant::now() + Duration::from_secs(retry_after.saturating_add(1).min(61));
        self.edit_backoff_until = Some(until);
        tracing::warn!("{label} hit Telegram rate limit, backing off for {retry_after}s");
        true
    }
}

#[cfg(test)]
pub(super) fn truncate_for_live_update(text: &str, max_len: usize) -> String {
    if max_len == 0 {
        return String::new();
    }
    split_text(text, max_len)
        .into_iter()
        .next()
        .unwrap_or_default()
}

fn render_placeholder_html(status: &str, limits_banner: Option<&str>) -> String {
    let status = html_escape::encode_safe(status);
    match limits_banner {
        Some(limits_banner) if !limits_banner.is_empty() => {
            format!(
                "{}\n<i>{status}</i>",
                html_escape::encode_safe(limits_banner)
            )
        }
        _ => format!("<i>{status}</i>"),
    }
}

fn turn_start_banner(
    limits_inline: Option<String>,
    session: &crate::models::SessionRecord,
) -> Option<String> {
    let mut lines = Vec::new();
    if let Some(limits_inline) = limits_inline.filter(|value| !value.trim().is_empty()) {
        lines.push(limits_inline);
    }
    if session.service_tier.as_deref() == Some("fast") {
        lines.push(
            "⚡ Fast mode is ON for this session; Codex may use faster inference with higher plan usage. Disable it with `/fast off`.".to_string(),
        );
    }
    if lines.is_empty() {
        None
    } else {
        Some(lines.join("\n"))
    }
}

fn progress_status_text(text: &str) -> String {
    let text = text.trim();
    if text.is_empty() {
        "⏳".to_string()
    } else {
        format!("⏳ {text}")
    }
}

async fn enrich_audio_transcripts(
    shared: &Arc<AppShared>,
    request: &mut TurnRequest,
    workspace: &TurnWorkspace,
    sink: &Arc<Mutex<LiveTurnSink>>,
) {
    let Some(model_dir) = shared.handy_model_dir.clone() else {
        return;
    };

    let total = request
        .attachments
        .iter()
        .filter(|attachment| {
            matches!(
                attachment.kind,
                AttachmentKind::Audio | AttachmentKind::Voice
            )
        })
        .count();

    if total == 0 {
        return;
    }

    for (idx, attachment) in request
        .attachments
        .iter_mut()
        .filter(|attachment| {
            matches!(
                attachment.kind,
                AttachmentKind::Audio | AttachmentKind::Voice
            )
        })
        .enumerate()
    {
        let label = format!(
            "Transcribing audio {}/{} with Handy model...",
            idx + 1,
            total
        );
        sink.lock()
            .await
            .activity_phase(super::activity::Phase::Voice)
            .await;
        if let Err(error) = sink.lock().await.set_progress(label).await {
            tracing::debug!("failed to update transcription progress: {error:#}");
        }

        match transcribe_audio_file(
            model_dir.clone(),
            attachment.path.clone(),
            workspace.root.clone(),
        )
        .await
        {
            Ok(transcript) => {
                attachment.transcript = Some(transcript);
            }
            Err(error) => {
                tracing::warn!(
                    "audio transcription failed for {}: {error:#}",
                    attachment.path.display()
                );
            }
        }
    }
}

fn has_preferred_audio_transcript(attachment: &LocalAttachment) -> bool {
    matches!(
        attachment.kind,
        AttachmentKind::Audio | AttachmentKind::Voice
    ) && attachment.transcript.is_some()
}

fn is_default_attachment_prompt(prompt: &str) -> bool {
    prompt.trim() == "Analyze the attached files."
}

fn prepare_turn_workspace(
    session: &crate::models::SessionRecord,
    turn_id: i64,
) -> Result<TurnWorkspace> {
    let root = session
        .cwd
        .join(".telecodex")
        .join("turns")
        .join(format!("{turn_id}-{}", Uuid::now_v7()));
    let out_dir = root.join("out");
    crate::delivery::files::Directory::create(&out_dir)?;
    Ok(TurnWorkspace { root, out_dir })
}

pub(super) fn prepare_runtime_request(
    session: &crate::models::SessionRecord,
    request: &TurnRequest,
    workspace: &TurnWorkspace,
) -> TurnRequest {
    let mut user_prompt_sections = Vec::new();
    let mut instruction_sections = Vec::new();
    let non_transcript_attachment_lines = request
        .attachments
        .iter()
        .filter(|attachment| !has_preferred_audio_transcript(attachment))
        .map(|attachment| {
            let mime = attachment.mime_type.as_deref().unwrap_or("unknown");
            format!(
                "- {} -> {} ({mime}, {})",
                attachment.file_name,
                attachment.path.display(),
                attachment_kind_label(attachment.kind)
            )
        })
        .collect::<Vec<_>>();
    let transcript_texts = request
        .attachments
        .iter()
        .filter_map(|attachment| {
            attachment
                .transcript
                .as_ref()
                .map(|transcript| transcript.text.trim())
        })
        .filter(|text| !text.is_empty())
        .collect::<Vec<_>>();

    let omit_default_attachment_prompt = is_default_attachment_prompt(&request.prompt)
        && !transcript_texts.is_empty()
        && request
            .attachments
            .iter()
            .all(has_preferred_audio_transcript);

    if !request.prompt.trim().is_empty() && !omit_default_attachment_prompt {
        user_prompt_sections.push(request.prompt.trim().to_string());
    }

    for transcript_text in transcript_texts {
        user_prompt_sections.push(transcript_text.to_string());
    }

    if !non_transcript_attachment_lines.is_empty() {
        user_prompt_sections.push(format!(
            "Local files for this turn:\n{}\nUse these exact files as input if the request refers to an attachment.",
            non_transcript_attachment_lines.join("\n")
        ));
    }

    if !request.attachments.is_empty() && !non_transcript_attachment_lines.is_empty() {
        instruction_sections.push(format!(
            "Attached local files:\n{}\nRead and use them if relevant.",
            non_transcript_attachment_lines.join("\n")
        ));
    }

    instruction_sections.push(format!(
        "If you generate final deliverable images or files for the user, save only the final files in this directory:\n{}\nTelecodex automatically uploads files from that directory back to Telegram after your turn completes. Do not use /tmp paths, local Markdown image links, base64 blobs, or invented upload methods to deliver files. view_image is only for local inspection. Keep intermediate scratch files outside this directory.",
        workspace.out_dir.display()
    ));

    let mut runtime_request = request.clone();
    runtime_request.prompt = user_prompt_sections.join("\n\n");
    runtime_request.runtime_instructions = Some(instruction_sections.join("\n\n"));
    if runtime_request.prompt.trim().is_empty() {
        runtime_request.prompt = "Follow the session instructions.".to_string();
    }
    if session.session_prompt.is_some() {
        tracing::debug!("session prompt is active for {:?}", session.key);
    }
    runtime_request
}

async fn enrich_runtime_request_with_context_pressure(
    session: &crate::models::SessionRecord,
    request: TurnRequest,
) -> TurnRequest {
    let Some(note) = context_pressure_note_for_session(session).await else {
        return request;
    };
    apply_context_pressure_note_to_request(request, &note)
}

fn apply_context_pressure_note_to_request(mut request: TurnRequest, note: &str) -> TurnRequest {
    // Codex app-server applies developer instructions when a thread is started or
    // resumed, but existing-thread resume instructions are not a reliable
    // per-turn delivery channel. Put the runtime note into the next turn's input
    // so the model sees it immediately on milestone crossings.
    request.prompt = if request.prompt.trim().is_empty() {
        note.to_string()
    } else {
        format!("{note}\n\nUser message:\n{}", request.prompt)
    };
    request
}

async fn context_pressure_note_for_session(
    session: &crate::models::SessionRecord,
) -> Option<String> {
    let python = std::env::var("TELECODEX_CONTEXT_PRESSURE_PYTHON")
        .unwrap_or_else(|_| "python3".to_string());
    let budimo_root = PathBuf::from(
        std::env::var("TELECODEX_CONTEXT_PRESSURE_BUDIMO_ROOT")
            .unwrap_or_else(|_| "/home/hermes/mobius-workspace/repos/budimo".to_string()),
    );
    let pythonpath = [
        budimo_root.join("modules/context-common"),
        budimo_root.join("modules/context-check"),
        budimo_root.join("modules/context-pressure"),
    ]
    .into_iter()
    .map(|path| path.display().to_string())
    .collect::<Vec<_>>()
    .join(":");
    let mut command = tokio::process::Command::new(python);
    command
        .arg("-m")
        .arg("context_pressure.preturn")
        .arg("--agent")
        .arg("o")
        .arg("--thread-id")
        .arg(session.key.thread_id.to_string())
        .env("PYTHONPATH", pythonpath);
    if let Ok(store) = std::env::var("CONTEXT_PRESSURE_ACTIVATION_STORE") {
        command.arg("--store").arg(store);
    }
    if let Ok(state_store) = std::env::var("CONTEXT_PRESSURE_STATE_STORE") {
        command.arg("--state-store").arg(state_store);
    }
    if std::env::var("CONTEXT_PRESSURE_ALLOW_DRY_RUN").as_deref() == Ok("1") {
        command.arg("--allow-dry-run");
    }
    let output = match tokio::time::timeout(Duration::from_millis(900), command.output()).await {
        Ok(Ok(output)) => output,
        Ok(Err(error)) => {
            tracing::debug!("context pressure preturn helper failed to spawn: {error:#}");
            return None;
        }
        Err(_) => {
            tracing::debug!("context pressure preturn helper timed out");
            return None;
        }
    };
    if !output.status.success() {
        tracing::debug!(
            "context pressure preturn helper exited with status {:?}",
            output.status.code()
        );
        return None;
    }
    let note = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if note.is_empty() { None } else { Some(note) }
}

fn enrich_runtime_request_with_codex_history(
    session: &crate::models::SessionRecord,
    mut request: TurnRequest,
) -> TurnRequest {
    let Some(thread_id) = session.codex_thread_id.as_deref() else {
        return request;
    };
    let Ok(history) = read_thread_history(&default_codex_home(), thread_id, 8) else {
        return request;
    };
    if history.is_empty() {
        return request;
    }
    let context = format_codex_history_context(&history);
    if context.is_empty() {
        return request;
    }
    request.runtime_instructions = Some(match request.runtime_instructions.take() {
        Some(existing) if !existing.trim().is_empty() => format!("{existing}\n\n{context}"),
        _ => context,
    });
    request
}

pub(super) fn format_codex_history_context(entries: &[CodexHistoryEntry]) -> String {
    let mut lines = vec![
        "Recent conversation context from the selected Codex session:".to_string(),
        "Use this as prior chat history and continue from it instead of starting from scratch."
            .to_string(),
    ];
    for entry in entries {
        let label = if entry.role == "assistant" {
            "Assistant"
        } else {
            "User"
        };
        lines.push(format!(
            "{label}: {}",
            truncate_history_context(&entry.text).replace('\n', " ")
        ));
    }
    lines.join("\n")
}

fn truncate_history_context(text: &str) -> String {
    const LIMIT: usize = 900;
    if text.chars().count() <= LIMIT {
        return text.to_string();
    }
    text.chars().take(LIMIT).collect::<String>() + "..."
}

fn spawn_chat_action_task(
    telegram: TelegramClient,
    chat_id: i64,
    thread_id: Option<i64>,
    cancel: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    crate::telegram::spawn_with_private_output(async move {
        while !cancel.is_cancelled() {
            if let Err(error) = telegram
                .send_chat_action(chat_id, thread_id, ChatAction::Typing)
                .await
            {
                tracing::debug!("sendChatAction failed: {error:#}");
            }
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = sleep(Duration::from_secs(4)) => {}
            }
        }
    })
}

// Optional UI metadata must never hold native start behind filesystem scans or a
// cache refresh. /limits retains its explicit lookup; a turn only uses fresh cache.
fn cached_limits_for_turn(
    shared: &Arc<AppShared>,
    read: impl FnOnce() -> Result<Option<LimitsSnapshot>> + Send + 'static,
) -> Option<LimitsSnapshot> {
    let cache = shared.limits_cache.try_lock().ok()?;
    if let Some(cached) = cache.as_ref()
        && cached.fetched_at.elapsed() < Duration::from_secs(60)
    {
        return cached.snapshot.clone();
    }
    drop(cache);
    let shared = shared.clone();
    tokio::spawn(async move {
        // Single flight: do not queue readers behind an existing refresh or /limits.
        let Ok(mut cache) = shared.limits_cache.try_lock() else {
            return;
        };
        if cache
            .as_ref()
            .is_some_and(|cached| cached.fetched_at.elapsed() < Duration::from_secs(60))
        {
            return;
        }
        let snapshot = match tokio::task::spawn_blocking(read).await {
            Ok(Ok(snapshot)) => snapshot,
            result => {
                tracing::warn!("failed to refresh optional limits snapshot: {result:?}");
                None
            }
        };
        // Also cache absence/error for one TTL to prevent a refresh storm.
        *cache = Some(CachedLimitsSnapshot {
            fetched_at: Instant::now(),
            snapshot,
        });
    });
    None
}

pub(super) fn resolve_session_codex_binding_from_history(
    shared: &Arc<AppShared>,
    session: crate::models::SessionRecord,
) -> Result<crate::models::SessionRecord> {
    if session.force_fresh_thread || !shared.config.codex.auto_attach_latest_history {
        return Ok(session);
    }
    if let Some(id) = session.codex_thread_id.as_deref() {
        if shared
            .store
            .bot_state_value(&format!("catalog_binding:{}", session.id))?
            .as_deref()
            == Some(id)
        {
            // Explicit existing-ID attachment must never auto-switch to latest local history.
            return Ok(session);
        }
    }
    let codex_home = default_codex_home();
    if let Some(thread_id) = session.codex_thread_id.as_deref() {
        if crate::codex_history::is_thread_active(&codex_home, thread_id)? {
            return Ok(session);
        }
    }
    let Some(summary) = latest_thread_for_cwd(&codex_home, &session.cwd)? else {
        return Ok(session);
    };
    shared
        .store
        .set_session_codex_thread(session.key, &summary.id)?;
    if !session_title_is_present(&session) {
        shared.store.set_session_title(
            session.key,
            Some(summary.title.trim()).filter(|title| !title.is_empty()),
        )?;
    }
    shared
        .store
        .get_session(session.key)?
        .ok_or_else(|| anyhow!("failed to reload bound session"))
}

async fn send_generated_artifacts(
    shared: &Arc<AppShared>,
    session: &crate::models::SessionRecord,
    turn_id: i64,
    out_dir: &crate::delivery::files::Directory,
) -> Result<()> {
    out_dir.ensure_linked()?;
    for name in out_dir.names(65)? {
        if !out_dir.is_regular(&name)? {
            continue;
        }
        let filename = name.to_string_lossy().to_string();
        let manifest = shared.store.artifact_manifest(turn_id, &filename)?;
        let field = manifest.field.as_str();
        let method = match field {
            "photo" => "sendPhoto",
            "audio" => "sendAudio",
            "video" => "sendVideo",
            _ => "sendDocument",
        };
        let public = manifest.payload(session.key.chat_id, session.key.thread_id);
        let item = shared.store.artifact_item(turn_id, &filename)?;
        match shared.store.begin_output_operation(
            turn_id,
            session.key,
            &item,
            0,
            method,
            &public,
        )? {
            crate::delivery::Operation::Known(_) => {}
            crate::delivery::Operation::Held => {
                bail!("artifact delivery is uncertain; no resubmit")
            }
            crate::delivery::Operation::Send(proof) => {
                let action = match field {
                    "photo" => ChatAction::UploadPhoto,
                    "audio" => ChatAction::UploadAudio,
                    "video" => ChatAction::UploadVideo,
                    _ => ChatAction::UploadDocument,
                };
                let _ = shared
                    .telegram
                    .send_chat_action(
                        session.key.chat_id,
                        Some(session.key.thread_id).filter(|id| *id > 0),
                        action,
                    )
                    .await;
                out_dir.ensure_linked()?;
                let file = out_dir.open_file(&name)?;
                let result = shared
                    .telegram
                    .deliver_artifact(&proof, file, shared.config.telegram.delivery_v1)
                    .await;
                shared
                    .store
                    .finish_output_operation(&proof, result.as_ref().ok())?;
                result?;
            }
        }
    }
    out_dir.ensure_linked()?;
    Ok(())
}

fn attachment_kind_label(kind: AttachmentKind) -> &'static str {
    match kind {
        AttachmentKind::Image => "image",
        AttachmentKind::Text => "text",
        AttachmentKind::Audio => "audio",
        AttachmentKind::Voice => "voice",
        AttachmentKind::Video => "video",
        AttachmentKind::Document => "document",
    }
}

pub(super) fn classify_document_kind(
    mime_type: Option<&str>,
    file_name: Option<&str>,
) -> AttachmentKind {
    let mime_type = mime_type.unwrap_or_default().to_ascii_lowercase();
    if mime_type.starts_with("image/") {
        return AttachmentKind::Image;
    }
    if mime_type.starts_with("text/")
        || matches!(
            file_name
                .and_then(|name| Path::new(name).extension())
                .and_then(|value| value.to_str())
                .map(|value| value.to_ascii_lowercase())
                .as_deref(),
            Some("txt" | "md" | "json" | "yaml" | "yml" | "toml" | "csv" | "tsv" | "log")
        )
    {
        return AttachmentKind::Text;
    }
    AttachmentKind::Document
}

pub(super) fn sanitize_file_name(file_name: &str, fallback_extension: &str) -> String {
    let mut cleaned = file_name
        .chars()
        .map(|ch| match ch {
            'a'..='z' | 'A'..='Z' | '0'..='9' | '.' | '_' | '-' => ch,
            _ => '_',
        })
        .collect::<String>();
    if cleaned.is_empty() {
        cleaned = format!("file.{fallback_extension}");
    } else if Path::new(&cleaned).extension().is_none() && !fallback_extension.is_empty() {
        cleaned.push('.');
        cleaned.push_str(fallback_extension);
    }
    cleaned
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::SearchMode;

    fn delivered(id: i64) -> (u16, serde_json::Value) {
        (
            200,
            serde_json::json!({"ok":true,"result": {
                "message_id":id,"chat":{"id":1,"type":"private"},
                "message_thread_id":2,"text":"receipt"
            }}),
        )
    }

    fn limited(seconds: u64) -> (u16, serde_json::Value) {
        (
            429,
            serde_json::json!({"ok":false,"description":"rate limited",
            "parameters":{"retry_after":seconds}}),
        )
    }

    async fn delivery_sink(
        mut replies: Vec<(u16, serde_json::Value)>,
        draft: bool,
        placeholder: bool,
        chunk_size: usize,
    ) -> (
        LiveTurnSink,
        tempfile::TempDir,
        std::thread::JoinHandle<Vec<(String, serde_json::Value)>>,
    ) {
        replies.insert(
            0,
            (
                200,
                serde_json::json!({"ok":true,"result": {
                    "id":123,"is_bot":true,"first_name":"Fixture"
                }}),
            ),
        );
        let (api, server) = crate::telegram::tests::serve_api(replies);
        let dir = tempfile::tempdir().unwrap();
        let mut config: Config = toml::from_str(&format!(
            "db_path='{}'\nstartup_admin_ids=[100]\nedit_debounce_ms=0\nmax_text_chunk={chunk_size}\n\
             [telegram]\nbot_token='synthetic'\napi_base='{api}'\nshow_unfinished_messages=true\n\
             [codex]\ndefault_cwd='{}'\n",
            dir.path().join("state.sqlite").display(), dir.path().display()
        )).unwrap();
        config.telegram.use_message_drafts = draft;
        let app = App::bootstrap(config).await.unwrap();
        let session = session_with_service_tier(None);
        let sink = if draft {
            LiveTurnSink::new_draft(app.shared, &session, None, 1)
        } else {
            LiveTurnSink::new_preview(
                app.shared,
                &session,
                None,
                placeholder.then_some(TelegramMessageRef {
                    chat_id: 1,
                    message_id: 500,
                }),
            )
        };
        (sink, dir, server)
    }

    #[tokio::test]
    async fn final_delivery_retries_actual_send_and_edit_rate_limits() {
        for placeholder in [false, true] {
            let (mut sink, _dir, server) =
                delivery_sink(vec![limited(0), delivered(501)], false, placeholder, 4000).await;
            sink.pending_text = "final answer".to_string();
            sink.finish(None).await.unwrap();
            assert!(sink.message_committed);
            assert_eq!(sink.last_flushed_text, "final answer");
            let requests = server.join().unwrap();
            let method = if placeholder {
                "/editMessageText"
            } else {
                "/sendMessage"
            };
            assert_eq!(requests.len(), 3);
            assert!(requests[1].0.contains(method));
            assert!(requests[2].0.contains(method));
            assert_eq!(requests[1].1["text"], requests[2].1["text"]);
        }
    }

    #[tokio::test]
    async fn final_delivery_waits_for_preview_and_draft_backoff() {
        for draft in [false, true] {
            let (mut sink, _dir, server) =
                delivery_sink(vec![limited(0), delivered(501)], draft, !draft, 4000).await;
            sink.pending_text = "preview answer".to_string();
            sink.flush(false).await.unwrap();
            assert!(
                sink.last_flushed_text.is_empty(),
                "a deferred edit was not delivered"
            );
            assert!(sink.edit_backoff_until.is_some());
            sink.pending_text = "final answer".to_string();
            sink.finish(None).await.unwrap();
            assert!(sink.message_committed);
            let requests = server.join().unwrap();
            assert!(requests[1].0.contains(if draft {
                "/sendMessageDraft"
            } else {
                "/editMessageText"
            }));
            assert!(requests[2].0.contains(if draft {
                "/sendMessage"
            } else {
                "/editMessageText"
            }));
            assert_eq!(requests[2].1["text"], "final answer");
        }
    }

    #[tokio::test]
    async fn partial_draft_final_retry_reuses_delivered_chunks() {
        let (mut sink, _dir, server) = delivery_sink(
            vec![delivered(501), limited(0), delivered(501), delivered(502)],
            true,
            false,
            5,
        )
        .await;
        sink.pending_text = "abcdefghij".to_string();
        sink.finish(None).await.unwrap();
        assert!(sink.message_committed);
        assert_eq!(sink.messages.len(), 2);
        let requests = server.join().unwrap();
        let sends = requests
            .iter()
            .filter(|(method, _)| method.contains("/sendMessage "))
            .collect::<Vec<_>>();
        assert_eq!(sends.len(), 3, "first chunk must not be sent twice");
        assert_eq!(
            sends
                .iter()
                .filter(|(_, body)| body["text"] == "abcde")
                .count(),
            1
        );
        assert!(requests[3].0.contains("/editMessageText"));
        assert_eq!(requests[3].1["message_id"], 501);
    }

    #[tokio::test]
    async fn persistent_final_rate_limit_fails_after_three_actual_attempts() {
        let (mut sink, _dir, server) =
            delivery_sink(vec![limited(0), limited(0), limited(0)], false, false, 4000).await;
        sink.pending_text = "final answer".to_string();
        let error = sink.finish(None).await.unwrap_err();
        assert!(error.to_string().contains("three attempts"));
        assert!(!sink.message_committed);
        assert!(sink.last_flushed_text.is_empty());
        assert_eq!(server.join().unwrap().len(), 4);
    }

    #[tokio::test]
    async fn final_delivery_deadline_bounds_existing_long_backoff() {
        let (mut sink, _dir, server) = delivery_sink(vec![], false, false, 4000).await;
        server.join().unwrap();
        tokio::time::pause();
        sink.pending_text = "final answer".to_string();
        sink.edit_backoff_until = Some(Instant::now() + Duration::from_secs(120));
        let started = tokio::time::Instant::now();
        let error = sink.finish(None).await.unwrap_err();
        assert!(error.to_string().contains("60 seconds"));
        assert!(started.elapsed() >= Duration::from_secs(60));
        assert!(started.elapsed() < Duration::from_secs(61));
        assert!(!sink.message_committed);
    }

    fn session_with_service_tier(service_tier: Option<&str>) -> crate::models::SessionRecord {
        crate::models::SessionRecord {
            id: 1,
            key: SessionKey::new(1, Some(2)),
            session_title: None,
            display_title: None,
            codex_thread_id: None,
            force_fresh_thread: false,
            updated_at: "2026-03-13T10:00:00Z".to_string(),
            cwd: std::env::temp_dir(),
            model: None,
            reasoning_effort: None,
            service_tier: service_tier.map(ToOwned::to_owned),
            collaboration_mode: None,
            session_prompt: None,
            sandbox_mode: "workspace-write".to_string(),
            approval_policy: "never".to_string(),
            search_mode: SearchMode::Disabled,
            add_dirs: vec![],
            busy: false,
        }
    }

    #[test]
    fn turn_start_banner_mentions_fast_mode() {
        let session = session_with_service_tier(Some("fast"));
        let banner = turn_start_banner(Some("Limits: ok".to_string()), &session).unwrap();

        assert!(banner.contains("Limits: ok"));
        assert!(banner.contains("⚡ Fast mode is ON"));
        assert!(banner.contains("/fast off"));
    }

    #[test]
    fn context_pressure_note_enters_turn_prompt_input() {
        let request = TurnRequest {
            session_key: SessionKey::new(1, Some(2)),
            from_user_id: 42,
            prompt: "Hi. What should we do next?".to_string(),
            runtime_instructions: Some("existing runtime instruction".to_string()),
            attachments: vec![],
            review_mode: None,
            override_search_mode: None,
        };

        let enriched = apply_context_pressure_note_to_request(
            request,
            "[CONTEXT PRESSURE] 200K reached; preserve state.",
        );

        assert!(
            enriched
                .prompt
                .starts_with("[CONTEXT PRESSURE] 200K reached; preserve state.")
        );
        assert!(enriched.prompt.contains(
            "User message:
Hi. What should we do next?"
        ));
        assert_eq!(
            enriched.runtime_instructions.as_deref(),
            Some("existing runtime instruction")
        );
    }
    #[test]
    fn turn_start_banner_omits_fast_mode_when_disabled() {
        let session = session_with_service_tier(None);
        let banner = turn_start_banner(Some("Limits: ok".to_string()), &session).unwrap();

        assert_eq!(banner, "Limits: ok");
    }
    #[tokio::test]
    async fn optional_limits_refresh_is_nonblocking_single_flight_and_caches_absence_or_error() {
        for outcome in ["snapshot", "absent", "error"] {
            let (sink, _dir, server) = delivery_sink(vec![], false, false, 4096).await;
            let shared = sink.shared.clone();
            let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let reads = calls.clone();
            let (started, waiting) = tokio::sync::oneshot::channel();
            let (release, gate) = std::sync::mpsc::channel();
            assert!(
                cached_limits_for_turn(&shared, move || {
                    reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    started.send(()).unwrap();
                    gate.recv_timeout(Duration::from_secs(3)).unwrap();
                    match outcome {
                        "snapshot" => Ok(Some(
                            serde_json::from_str::<LimitsSnapshot>(
                                r#"{"secondary":{"used_percent":25,"window_minutes":10080}}"#,
                            )
                            .unwrap(),
                        )),
                        "absent" => Ok(None),
                        _ => anyhow::bail!("synthetic metadata read failure"),
                    }
                })
                .is_none()
            );
            waiting.await.unwrap();
            // Represents the next turn reaching the provider path while IO is held.
            assert!(cached_limits_for_turn(&shared, || panic!("duplicate refresh")).is_none());
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
            let fast = session_with_service_tier(Some("fast"));
            assert!(
                turn_start_banner(None, &fast)
                    .unwrap()
                    .contains("/fast off")
            );
            release.send(()).unwrap();
            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    if let Ok(cache) = shared.limits_cache.try_lock()
                        && cache.is_some()
                    {
                        break;
                    }
                    sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
            let snapshot =
                cached_limits_for_turn(&shared, || panic!("fresh/negative cache ignored"));
            assert_eq!(snapshot.is_some(), outcome == "snapshot");
            if let Some(snapshot) = snapshot {
                assert!(format_limits_inline(&snapshot).is_some());
            }
            assert_eq!(server.join().unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn final_deltas_keep_marker_then_publication_cleans_and_exact_work_rearms_same_turn() {
        let deleted = (200, serde_json::json!({"ok":true,"result":true}));
        let (mut sink, _dir, server) = delivery_sink(
            vec![
                delivered(100),
                delivered(11),
                deleted.clone(),
                delivered(12),
                delivered(13),
                deleted,
                delivered(14),
            ],
            false,
            false,
            4096,
        )
        .await;
        sink.shared
            .telegram
            .send_message(SendMessage::html(1, Some(2), "Persistent picker".into()))
            .await
            .unwrap();
        let (activity, _task) = super::super::activity::Activity::start(
            sink.shared.clone(),
            sink.session_key,
            71,
            CancellationToken::new(),
        )
        .await;
        let wait_anchor = |shared: Arc<AppShared>, id| async move {
            tokio::time::timeout(Duration::from_secs(3), async {
                while shared.store.activity_messages().unwrap() != vec![(71, 1, Some(id))] {
                    sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
        };
        wait_anchor(sink.shared.clone(), 11).await;
        sink.activity = Some(activity.clone());
        sink.handle_event(CodexEvent::FinalAnswerStarted)
            .await
            .unwrap();
        for _ in 0..50 {
            sink.handle_event(CodexEvent::AssistantText("Composing final".into()))
                .await
                .unwrap();
        }
        assert_eq!(
            sink.shared.store.activity_messages().unwrap(),
            vec![(71, 1, Some(11))]
        );
        sink.handle_event(CodexEvent::FinalAnswerCompleted("Final one".into()))
            .await
            .unwrap();
        assert!(sink.shared.store.activity_messages().unwrap().is_empty());
        sink.handle_event(CodexEvent::QualifiedWork).await.unwrap();
        wait_anchor(sink.shared.clone(), 13).await;
        sink.handle_event(CodexEvent::FinalAnswerStarted)
            .await
            .unwrap();
        sink.handle_event(CodexEvent::AssistantText("Composing second final".into()))
            .await
            .unwrap();
        assert_eq!(
            sink.shared.store.activity_messages().unwrap(),
            vec![(71, 1, Some(13))]
        );
        sink.handle_event(CodexEvent::FinalAnswerCompleted("Final two".into()))
            .await
            .unwrap();
        sink.handle_event(CodexEvent::TurnEnded).await.unwrap();
        activity.accepted_update();
        assert!(sink.shared.store.activity_messages().unwrap().is_empty());
        let calls = server.join().unwrap();
        assert_eq!(calls.len(), 8);
        assert_eq!(calls[3].1["message_id"], 11);
        assert_eq!(calls[4].1["text"], "Final one");
        assert_eq!(calls[6].1["message_id"], 13);
        assert_eq!(calls[7].1["text"], "Final two");
        assert!(
            !calls
                .iter()
                .any(|(path, body)| path.contains("/deleteMessage ") && body["message_id"] == 100)
        );
        assert!(
            !calls
                .iter()
                .any(|(_, body)| body["text"] == "Composing final"
                    || body["text"] == "Composing second final")
        );
    }

    #[tokio::test]
    async fn activity_cleanup_failure_does_not_suppress_final_publication() {
        let failed = (
            403,
            serde_json::json!({"ok":false,"description":"cannot delete"}),
        );
        let (mut sink, _dir, server) = delivery_sink(
            vec![delivered(11), failed.clone(), failed, delivered(12)],
            false,
            false,
            4096,
        )
        .await;
        let (activity, _task) = super::super::activity::Activity::start(
            sink.shared.clone(),
            sink.session_key,
            71,
            CancellationToken::new(),
        )
        .await;
        // This scenario specifically exercises cleanup of an acknowledged anchor.
        tokio::time::timeout(Duration::from_secs(2), async {
            while sink.shared.store.activity_messages().unwrap()
                != vec![(71, sink.session_key.chat_id, Some(11))]
            {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        sink.activity = Some(activity);
        sink.handle_event(CodexEvent::ThreadStarted("fixture-thread".to_string()))
            .await
            .unwrap();
        sink.handle_event(CodexEvent::Progress("Running command".to_string()))
            .await
            .unwrap();
        sink.handle_event(CodexEvent::FinalAnswerCompleted(
            "Useful final answer".to_string(),
        ))
        .await
        .unwrap();
        sink.stop_activity().await; // Idempotent even after cosmetic failure.
        sink.finish(None).await.unwrap();
        assert_eq!(sink.last_flushed_text, "Useful final answer");
        let calls = server.join().unwrap();
        assert!(calls[2].0.contains("/deleteMessage "));
        assert!(calls[3].0.contains("/editMessageText "));
        assert!(calls[4].0.contains("/sendMessage "));
        assert_eq!(calls[4].1["text"], "Useful final answer");
        assert_eq!(
            sink.shared.store.activity_messages().unwrap(),
            vec![(71, sink.session_key.chat_id, Some(11))]
        );
    }
}
