//! Opt-in per-question presentation. Persistent facts never recreate an RPC responder.
use super::*;
use crate::store::questions::QuestionSet;
use crate::telegram::{QuestionMetadata, QuestionReply};

pub(super) struct Pending {
    pub turn: i64,
    pub request_id: NativeRequestId,
    closed: CancellationToken,
    responder: oneshot::Sender<UserInputDecision>,
}

fn render(set: &QuestionSet, index: usize, allow_cancel: bool) -> Result<SendMessage> {
    let q = &set.request.questions[index];
    let escape = |text: &str| html_escape::encode_safe(text).to_string();
    let mut plain = format!(
        "Вопрос от Codex\nДайте ответ, ответив на это сообщение свайпом.\n\nВопрос {} из {}. {}\n\n{}",
        index + 1,
        set.request.questions.len(),
        q.header,
        q.question
    );
    let mut text = format!(
        "<b>Вопрос от Codex</b>\n<i>Дайте ответ, ответив на это сообщение свайпом.</i>\n\n<b>Вопрос {} из {}. {}</b>\n\n{}",
        index + 1,
        set.request.questions.len(),
        escape(&q.header),
        escape(&q.question)
    );
    let mut rows = Vec::new();
    if let Some(options) = &q.options {
        for (i, option) in options.iter().enumerate() {
            let line = format!("\n\n{}. {} — {}", i + 1, option.label, option.description);
            plain.push_str(&line);
            text.push_str(&escape(&line));
            rows.push(vec![InlineKeyboardButton {
                text: option.label.chars().take(80).collect(),
                callback_data: Some(format!("q2:{}:{index}:{i}", set.token)),
                url: None,
            }]);
        }
    }
    let hint = "\n\nМожно написать свой вариант. ❓";
    plain.push_str(hint);
    text.push_str(&escape(hint));
    // One canonical message, not chunks with ambiguous answer identity.
    if plain.encode_utf16().count() > 4096 {
        bail!("question exceeds one canonical Telegram message; full source retained");
    }
    if allow_cancel {
        rows.push(vec![InlineKeyboardButton {
            text: "Отменить работу".into(),
            callback_data: Some(format!("q2:{}:{index}:cancel", set.token)),
            url: None,
        }]);
    }
    let mut message = SendMessage::html(
        set.key.chat_id,
        Some(set.key.thread_id).filter(|id| *id != 0),
        text,
    );
    if !rows.is_empty() {
        message.reply_markup = Some(InlineKeyboardMarkup {
            inline_keyboard: rows,
        });
    }
    Ok(message)
}

async fn display(shared: &AppShared, set: &QuestionSet) -> Result<()> {
    let mut first_error = None;
    let allow_cancel = crate::telegram::scoped_private_output().is_none();
    for item in &set.items {
        let index = item.index;
        if shared
            .store
            .question_set(&set.token)?
            .is_none_or(|s| s.revoked)
        {
            break;
        }
        // Rendering is validated before claiming any external operation.
        let mut outgoing = match render(set, index, allow_cancel) {
            Ok(v) => v,
            Err(e) => {
                first_error.get_or_insert(e);
                continue;
            }
        };
        if !shared.store.claim_question_display(&set.token, index)? {
            continue;
        }
        if shared.config.telegram.trusted_broker {
            outgoing.brazikai_question = Some(QuestionMetadata {
                schema: 2,
                request_key: set.token.clone(),
                question_id: set.items[index].id.clone(),
                question_index: index,
                question_count: set.items.len(),
                revision: 1,
                owner_user_id: set.owner,
                native_thread_id: set.request.thread_id.clone(),
                native_turn_id: set.request.turn_id.clone(),
                native_request_id: set.request_id.clone(),
                item_id: set.request.item_id.clone(),
            });
        }
        match shared.telegram.send_message(outgoing).await {
            Ok(message)
                if message.chat.id == set.key.chat_id
                    && message.message_thread_id.unwrap_or(0) == set.key.thread_id =>
            {
                // A failed receipt commit leaves 'sending': hold, never blind resend.
                if let Err(error) =
                    shared
                        .store
                        .question_display_receipt(set, index, Some(message.message_id))
                {
                    first_error.get_or_insert(error);
                }
            }
            Ok(_) => {
                if let Err(error) = shared.store.question_display_receipt(set, index, None) {
                    first_error.get_or_insert(error);
                }
                first_error.get_or_insert(anyhow!("question delivery did not confirm its topic"));
            }
            Err(error) => {
                if let Err(error) = shared.store.question_display_receipt(set, index, None) {
                    first_error.get_or_insert(error);
                }
                first_error.get_or_insert(error);
            }
        }
    }
    if let Some(error) = first_error {
        return Err(error);
    }
    Ok(())
}

pub(super) async fn begin(
    shared: Arc<AppShared>,
    key: SessionKey,
    turn: i64,
    owner: i64,
    id: NativeRequestId,
    request: UserInputRequest,
    closed: CancellationToken,
) -> Result<oneshot::Receiver<UserInputDecision>> {
    request.validate()?;
    let set = QuestionSet {
        token: Uuid::now_v7().simple().to_string(),
        key,
        owner,
        local_turn: turn,
        request_id: id.clone(),
        request,
        revoked: false,
        items: Vec::new(),
    };
    shared.store.create_question_set(&set)?;
    let set = shared
        .store
        .question_set(&set.token)?
        .context("question set missing after commit")?;
    let (responder, receiver) = oneshot::channel();
    shared.pending_questions_v2.lock().await.insert(
        set.token.clone(),
        Pending {
            turn,
            request_id: id,
            closed,
            responder,
        },
    );
    crate::telegram::spawn_with_private_output(async move {
        if display(&shared, &set).await.is_err() {
            // No request content, opaque tokens or private transport details in logs.
            tracing::warn!("question v2 display incomplete; durable state retained without replay");
            let _=shared.telegram.send_message(SendMessage::html(set.key.chat_id,Some(set.key.thread_id).filter(|id|*id!=0),
                "Не удалось подтвердить публикацию всех вопросов. Контекст сохранён; проверьте /questions и /status. Отправка с неизвестным исходом не повторяется.".into())).await;
        }
    });
    Ok(receiver)
}

async fn notice(shared: &AppShared, message: &Message, text: &str) -> Result<()> {
    if !crate::telegram::private_output_is_current()? {
        return Ok(());
    }
    shared
        .telegram
        .send_message(SendMessage::html(
            message.chat.id,
            message.message_thread_id,
            html_escape::encode_safe(text).to_string(),
        ))
        .await?;
    Ok(())
}

pub(super) async fn callback(app: &App, message: &Message, user: i64, data: &str) -> Result<bool> {
    if !data.starts_with("q2:") {
        return Ok(false);
    }
    let parts = data.split(':').collect::<Vec<_>>();
    let selected = if parts.len() == 4 {
        parts[2]
            .parse::<usize>()
            .ok()
            .map(|i| (parts[1], i, parts[3]))
    } else {
        None
    };
    let Some((token, index, action)) = selected else {
        return Ok(true);
    };
    let Some(set) = app.shared.store.question_set(token)? else {
        return Ok(true);
    };
    if set.key != SessionKey::new(message.chat.id, message.message_thread_id)
        || set.owner != user
        || set.items.get(index).and_then(|i| i.message_id) != Some(message.message_id)
    {
        notice(
            &app.shared,
            message,
            "Этот вопрос не принадлежит вам в этой теме. Ответ не передан.",
        )
        .await?;
        return Ok(true);
    }
    if action == "cancel" {
        if !app.shared.store.question_scope_current(&set)? {
            return Ok(true);
        }
        let live = app
            .shared
            .pending_questions_v2
            .lock()
            .await
            .get(token)
            .is_some_and(|p| !p.closed.is_cancelled() && !p.responder.is_closed());
        if !live {
            notice(
                &app.shared,
                message,
                "Этот control уже закрыт. Работа не отменена.",
            )
            .await?;
            return Ok(true);
        }
        app.shared.store.revoke_question_sets(set.key)?;
        if let Some(pending) = app.shared.pending_questions_v2.lock().await.remove(token) {
            let _ = pending.responder.send(UserInputDecision::Cancel);
        }
        if live {
            app.stop_session(set.key, set.owner).await?;
        }
        return Ok(true);
    }
    let value = action
        .parse::<usize>()
        .ok()
        .and_then(|i| set.request.questions[index].options.as_ref()?.get(i))
        .map(|o| o.label.clone());
    if let Some(value) = value {
        let retained = app.shared.config.telegram.question_retention_v1;
        let value = if retained {
            value.trim().to_string()
        } else {
            value
        };
        accept(app, message, set, index, value, retained).await?;
    }
    Ok(true)
}

pub(super) async fn text(
    app: &App,
    message: &Message,
    user: i64,
    text: &str,
    proof: Option<&QuestionReply>,
) -> Result<bool> {
    if text.is_empty()
        || message.document.is_some()
        || !message.photo.is_empty()
        || message.audio.is_some()
        || message.voice.is_some()
        || message.video.is_some()
    {
        return Ok(false);
    }
    let Some(reply) = message.reply_to_message.as_ref() else {
        return Ok(false);
    };
    let key = SessionKey::new(message.chat.id, message.message_thread_id);
    let Some((token, index)) = app
        .shared
        .store
        .question_for_message(key, reply.message_id)?
    else {
        let known = app
            .shared
            .store
            .known_question_receipt(key.chat_id, reply.message_id)?;
        let unrecorded = reply
            .from
            .as_ref()
            .is_some_and(|u| u.is_bot && u.id == app.shared.bot_id)
            && reply.text.as_deref().is_some_and(|t| {
                t.trim_start_matches("<b>").starts_with("Вопрос от Codex")
                    || t.starts_with("Codex question ")
            });
        if known || unrecorded {
            notice(
                &app.shared,
                message,
                "Не удалось подтвердить вопрос. Ответ удержан; проверьте /status.",
            )
            .await?;
            return Ok(true);
        }
        return Ok(false);
    };
    let set = app
        .shared
        .store
        .question_set(&token)?
        .context("question receipt has no origin")?;
    if set.owner != user {
        notice(
            &app.shared,
            message,
            "Этот вопрос адресован другому пользователю. Ответ не передан.",
        )
        .await?;
        return Ok(true);
    }
    if app.shared.config.telegram.trusted_broker
        && !proof.is_some_and(|p| {
            (p.schema == 2 || (p.schema == 3 && app.shared.config.telegram.question_retention_v1))
                && p.request_key == token
                && p.question_id == set.items[index].id
                && p.message_id == reply.message_id
                && p.revision == 1
        })
    {
        notice(
            &app.shared,
            message,
            "Broker не подтвердил точный вопрос и receipt. Ответ удержан.",
        )
        .await?;
        return Ok(true);
    }
    accept(
        app,
        message,
        set,
        index,
        text.to_string(),
        proof.is_some_and(|p| p.schema == 3),
    )
    .await?;
    Ok(true)
}

async fn accept(
    app: &App,
    message: &Message,
    set: QuestionSet,
    index: usize,
    value: String,
    retained: bool,
) -> Result<()> {
    let shared = &app.shared;
    let stopping = {
        let workers = app.workers.lock().await;
        workers
            .get(&set.key)
            .and_then(|w| w.cancel.lock().expect("cancel mutex poisoned").clone())
            .is_some_and(|c| c.is_cancelled())
    };
    if stopping {
        notice(shared, message, "Работа остановлена. Ответ не передан.").await?;
        return Ok(());
    }
    let update = HUMAN_UPDATE_ID
        .try_with(|id| *id)
        .context("question answer requires durable ingress")?;
    if set.revoked {
        notice(shared, message, "Вопрос отменён. Ответ не передан.").await?;
        return Ok(());
    }
    if retained {
        if !shared.config.telegram.question_retention_v1 {
            bail!("retention reply requires explicit opt-in");
        }
        // No local answer mutation precedes the independently checked fresh grant.
        if shared.store.retention_origin(&set, index).is_err() {
            notice(
                shared,
                message,
                "Привязка вопроса изменена или не подтверждена. Ответ удержан.",
            )
            .await?;
            return Ok(());
        }
        if super::question_retention::enqueue(
            shared,
            &set,
            index,
            update,
            &value,
            crate::question_retention::DispatchKind::Start,
        )
        .await
        .is_err()
        {
            // The private request can only create/read a grant, never dispatch.
            // No native answer mutation or provider write has occurred here.
            notice(
                shared,
                message,
                "Подтверждение ответа недоступно. Ответ удержан; проверьте /status.",
            )
            .await?;
            return Ok(());
        }
    }
    if set.revoked
        || !(shared.store.question_scope_current(&set)?
            || (retained && shared.store.retention_scope_current(&set)?))
    {
        notice(
            shared,
            message,
            "Вопрос отменён или привязка изменена. Ответ не передан.",
        )
        .await?;
        return Ok(());
    }
    let mut live = shared.pending_questions_v2.lock().await;
    let open = live
        .get(&set.token)
        .is_some_and(|p| !p.closed.is_cancelled() && !p.responder.is_closed());
    let (late_allowed, _) = shared
        .store
        .question_late_state_with_retention(&set, shared.config.telegram.question_retention_v1)?;
    if !open && !late_allowed {
        drop(live);
        notice(
            shared,
            message,
            "Исход работы не подтверждён как завершённый. Ответ удержан; проверьте /status.",
        )
        .await?;
        return Ok(());
    }
    if !shared
        .store
        .admit_question_v2_answer(&set, index, update, &value, open)?
    {
        return Ok(());
    }
    let current = shared
        .store
        .question_set(&set.token)?
        .context("question origin missing")?;
    if open {
        let count = current.items.iter().filter(|i| i.answer.is_some()).count();
        if count == current.items.len() {
            shared.store.submit_question_v2_answers(&current)?;
            let pending = live
                .remove(&set.token)
                .context("live question responder missing")?;
            let mut response = UserInputResponse::default();
            for item in &current.items {
                response.answers.insert(
                    item.id.clone(),
                    QuestionAnswer {
                        answers: vec![item.answer.clone().expect("all answered")],
                    },
                );
            }
            let _ = pending.responder.send(UserInputDecision::Answers(response));
        }
        drop(live);
        notice(
            shared,
            message,
            &format!(
                "Принят ответ на вопрос {}. Ответов: {} из {}.",
                index + 1,
                count,
                current.items.len()
            ),
        )
        .await?;
        return Ok(());
    }
    drop(live);
    let q = &set.request.questions[index];
    let mut prompt = format!(
        "Late answer to a completed Codex question. Continue in this same native thread.\nNative request: {}\nParent turn: {}\nQuestion ID: {}\nQuestion: {}\nAnswer revision: {}\nUser answer: {}",
        serde_json::to_string(&set.request_id)?,
        set.request.turn_id,
        q.id,
        q.question,
        current.items[index].revision,
        value
    );
    if retained {
        prompt = format!(
            "Late answer to a completed Codex question. Continue in this same logical conversation.\nQuestion {}: {}\nAnswer revision: {}\nUser answer: {}",
            index + 1,
            q.question,
            current.items[index].revision,
            value
        );
    }
    for saved in shared.store.saved_question_answers(&current)? {
        if saved.index != index {
            let q = &set.request.questions[saved.index];
            let identity = if retained {
                (saved.index + 1).to_string()
            } else {
                q.id.clone()
            };
            prompt.push_str(&format!("\nPreviously saved local answer (not sent to the closed RPC): question {}: {}\nAnswer revision {}: {}",identity,q.question,saved.revision,saved.answer.unwrap_or_default()));
        }
    }
    // Readiness notification bridges the normal queue→active gap without another worker.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let notified = shared.question_turn_changed.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let (allowed, waiting) = shared.store.question_late_state_with_retention(
            &set,
            shared.config.telegram.question_retention_v1,
        )?;
        if !allowed {
            notice(
                shared,
                message,
                "Поздний ответ сохранён, но отправка удержана: stop, binding или UNKNOWN.",
            )
            .await?;
            return Ok(());
        }
        // A false result with an active handle is a definite rejection (or no
        // transmission). Unknown acknowledgement returns true and never queues.
        let had_active = {
            let workers = app.workers.lock().await;
            workers
                .get(&set.key)
                .is_some_and(|w| w.steer.lock().expect("steer mutex poisoned").is_some())
        };
        if app
            .try_steer_active_turn(set.key, set.owner, &prompt)
            .await?
        {
            shared.store.link_saved_question_answers(update)?;
            return Ok(());
        }
        let (allowed, still_waiting) = shared.store.question_late_state_with_retention(
            &set,
            shared.config.telegram.question_retention_v1,
        )?;
        if !allowed {
            continue;
        }
        if had_active || (!waiting && !still_waiting) {
            app.enqueue_question_turn(
                TurnRequest {
                    session_key: set.key,
                    from_user_id: set.owner,
                    prompt,
                    runtime_instructions: None,
                    attachments: Vec::new(),
                    review_mode: None,
                    override_search_mode: None,
                },
                &message.chat.kind,
                set.token.clone(),
            )
            .await?;
            return Ok(());
        }
        if tokio::time::timeout_at(deadline, notified).await.is_err() {
            notice(shared,message,"Поздний ответ сохранён. Готовность turn не подтверждена; автоматический повтор удержан.").await?;
            return Ok(());
        }
    }
}

fn summary(sets: &[QuestionSet]) -> String {
    if sets.is_empty() {
        return "Сейчас в этом диалоге нет сохранённых вопросов от Codex.".into();
    }
    let mut lines = vec!["Сохранённые вопросы от Codex".to_string()];
    for set in sets {
        let count = set.items.iter().filter(|i| i.answer.is_some()).count();
        lines.push(format!(
            "\nСохранено ответов: {} из {}.",
            count,
            set.items.len()
        ));
        for item in &set.items {
            let question = &set.request.questions[item.index];
            let state = if set.revoked {
                "Вопрос отменён."
            } else if item.answer.is_some() {
                // A local answer and a Telegram question receipt do not prove native acceptance.
                "Ответ сохранён; передачу Codex проверьте через /status."
            } else if item.delivery == "received" {
                "Ответ пока не сохранён."
            } else {
                "Публикация исходного вопроса не подтверждена. Проверьте /status."
            };
            lines.push(format!(
                "\n{}. {}\n{}\n{}",
                item.index + 1,
                question.header,
                question.question,
                state
            ));
        }
    }
    lines.push("\nЧтобы ответить, найдите исходное сообщение с вопросом и ответьте на него свайпом или через «Ответить». На эту сводку отвечать не нужно. После перезапуска или обрыва связи сначала проверьте /status: сохранённые ответы автоматически повторно не отправляются.".into());
    lines.join("\n")
}

pub(super) async fn show(shared: Arc<AppShared>, message: &Message, user: i64) -> Result<()> {
    let key = SessionKey::new(message.chat.id, message.message_thread_id);
    let sets = shared.store.question_sets_for_owner(key, user)?;
    for part in split_text(&summary(&sets), 4000) {
        notice(&shared, message, &part).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> QuestionSet {
        QuestionSet {token:"synthetic".into(),key:SessionKey::new(1,Some(7)),owner:10,local_turn:1,
            request_id:NativeRequestId::String("request".into()),revoked:false,items:Vec::new(),
            request:serde_json::from_value(serde_json::json!({"threadId":"thread","turnId":"turn","itemId":"item","isBlocking":true,
                "questions":[{"id":"first","header":"Header <&>","question":"Question 🌿","options":[{"label":"Yes","description":"Safe <&>"}]}]})).unwrap()}
    }

    #[test]
    fn empty_summary_is_scoped_to_this_conversation() {
        assert_eq!(
            summary(&[]),
            "Сейчас в этом диалоге нет сохранённых вопросов от Codex."
        );
    }

    #[test]
    fn summary_does_not_confuse_question_delivery_with_answer_acceptance() {
        let mut set = sample();
        set.items.push(crate::store::questions::QuestionItem {
            id: "first".into(),
            index: 0,
            message_id: Some(12),
            delivery: "received".into(),
            answer: None,
            revision: 0,
        });
        let unanswered = summary(&[set.clone()]);
        assert!(unanswered.contains("Question 🌿"));
        assert!(unanswered.contains("Ответ пока не сохранён."));
        assert!(unanswered.contains("Сохранено ответов: 0 из 1."));
        assert!(unanswered.contains("исходное сообщение"));
        assert!(unanswered.contains("автоматически повторно не отправляются"));
        set.items[0].answer = Some("Yes".into());
        let saved = summary(&[set.clone()]);
        assert!(saved.contains("Сохранено ответов: 1 из 1."));
        assert!(saved.contains("Ответ сохранён; передачу Codex проверьте через /status."));
        assert!(!saved.contains("передача подтверждена"));
        set.revoked = true;
        let revoked = summary(&[set]);
        assert!(revoked.contains("Вопрос отменён."));
        assert!(!revoked.contains("Ответ сохранён;"));
    }

    #[test]
    fn summary_holds_unconfirmed_question_publication_in_plain_language() {
        for delivery in ["prepared", "sending", "unknown"] {
            let mut set = sample();
            set.items.push(crate::store::questions::QuestionItem {
                id: "first".into(),
                index: 0,
                message_id: None,
                delivery: delivery.into(),
                answer: None,
                revision: 0,
            });
            let text = summary(&[set]);
            assert!(text.contains("Публикация исходного вопроса не подтверждена."));
            for technical in ["RPC", "receipt", "UNKNOWN", "restart"] {
                assert!(!text.contains(technical));
            }
        }
    }

    #[test]
    fn canonical_question_has_supported_html_and_one_exact_identity() {
        let set = sample();
        let message = render(&set, 0, true).unwrap();
        assert!(
            message
                .text
                .starts_with("<b>Вопрос от Codex</b>\n<i>Дайте ответ")
        );
        assert!(message.text.contains("Header &lt;&amp;&gt;"));
        assert!(message.text.contains("🌿"));
        assert_eq!(message.parse_mode, "HTML");
        assert!(message.brazikai_question.is_none());
        let keyboard = message.reply_markup.unwrap();
        assert_eq!(
            keyboard.inline_keyboard[0][0].callback_data.as_deref(),
            Some("q2:synthetic:0:0")
        );
    }

    #[test]
    fn oversized_question_is_retained_without_splitting_its_identity() {
        let mut set = sample();
        set.request.questions[0].question = "🌿".repeat(4096);
        assert!(render(&set, 0, true).is_err());
        assert_eq!(
            set.request.questions[0].question.encode_utf16().count(),
            8192
        );
    }
}
