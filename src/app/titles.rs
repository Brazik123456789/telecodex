//! Read-only display labels. Never change binding, native history or material bytes.
use super::*;

pub(super) fn with_display_title(
    shared: &AppShared,
    mut session: crate::models::SessionRecord,
) -> Result<crate::models::SessionRecord> {
    session.display_title = Some(display_title(shared, &session)?);
    Ok(session)
}

pub(super) fn display_title(
    shared: &AppShared,
    session: &crate::models::SessionRecord,
) -> Result<String> {
    resolve_title(
        session,
        shared.store.explicit_session_title(session.key)?.as_deref(),
        &shared.store.session_title_created_at(session.key)?,
        &default_codex_home(),
        &shared
            .config
            .telegram
            .conversation_catalog_source_cwd_aliases,
    )
}

fn resolve_title(
    session: &crate::models::SessionRecord,
    explicit: Option<&str>,
    created_at: &str,
    codex_home: &Path,
    aliases: &[PathBuf],
) -> Result<String> {
    if let Some(title) = explicit.map(str::trim).filter(|s| !s.is_empty()) {
        return Ok(title.to_string());
    }
    let local = session
        .session_title
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    // Recover only blank/the exact legacy auto placeholder. Unknown local titles
    // have no reliable provenance and must not be overwritten by metadata.
    if local.is_none() || local == Some("Материалы пользователя") {
        if let Some(id) = session.codex_thread_id.as_deref() {
            if let Ok(Some(thread)) = crate::codex_history::named_thread_by_id(codex_home, id) {
                let cwd = normalize_path(thread.cwd);
                if (cwd == normalize_path(session.cwd.clone())
                    || aliases.iter().any(|a| normalize_path(a.clone()) == cwd))
                    && thread.title != "Материалы пользователя"
                {
                    return Ok(thread.title);
                }
            }
        }
        // Creation time comes from the persisted slot/new-conversation boundary,
        // never updated_at, wall clock at display time or Telegram topic ID.
        let date = DateTime::parse_from_rfc3339(created_at)
            .map(|d| d.format("%Y-%m-%d").to_string())
            .unwrap_or_else(|_| created_at.chars().take(10).collect());
        return Ok(format!("Новый чат · {date}"));
    }
    Ok(local.unwrap().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bound_saved_name_repairs_only_qualified_auto_labels() {
        let (app, _db) = super::super::tests::sample_app();
        let key = SessionKey::new(100, Some(7));
        let mut session = app.ensure_session(key, 100).unwrap();
        session.codex_thread_id = Some("bound-title-thread".into());
        session.session_title = Some("Материалы пользователя".into());
        let home = tempfile::tempdir().unwrap();
        fs::create_dir(home.path().join("sessions")).unwrap();
        fs::write(home.path().join("sessions/rollout-title.jsonl"), format!("{{\"type\":\"session_meta\",\"timestamp\":\"2026-12-18T12:00:00Z\",\"payload\":{{\"timestamp\":\"2026-12-18T12:00:00Z\",\"id\":\"bound-title-thread\",\"cwd\":{}}}}}\n",serde_json::to_string(&session.cwd).unwrap())).unwrap();
        fs::write(home.path().join("session_index.jsonl"), "{\"id\":\"bound-title-thread\",\"thread_name\":\"Kroko координатор\",\"updated_at\":\"2026-12-20T00:00:00Z\"}\n").unwrap();
        let resolve = |s: &crate::models::SessionRecord, explicit| {
            resolve_title(s, explicit, "2026-12-18T12:00:00Z", home.path(), &[]).unwrap()
        };
        assert_eq!(resolve(&session, None), "Kroko координатор");
        assert_eq!(
            resolve(&session, Some("Материалы пользователя")),
            "Материалы пользователя"
        );
        session.session_title = Some("Chosen Telegram name".into());
        assert_eq!(resolve(&session, None), "Chosen Telegram name");
        session.session_title = None;
        session.cwd = PathBuf::from("/foreign");
        assert_eq!(resolve(&session, None), "Новый чат · 2026-12-18");
        assert_eq!(
            resolve_title(
                &session,
                None,
                "2026-12-18T12:00:00Z",
                home.path(),
                std::slice::from_ref(&app.shared.session_defaults.cwd)
            )
            .unwrap(),
            "Kroko координатор"
        );
        session.codex_thread_id = Some("another-thread".into());
        assert_eq!(resolve(&session, None), "Новый чат · 2026-12-18");
    }

    #[test]
    fn fallback_and_explicit_names_survive_restart_and_new_slot_generation() {
        let (app, db) = super::super::tests::sample_app();
        let key = SessionKey::new(100, Some(7));
        app.ensure_session(key, 100).unwrap();
        let born = app.shared.store.session_title_created_at(key).unwrap();
        app.shared
            .store
            .set_session_title(key, Some("Материалы пользователя"))
            .unwrap();
        let before = app.ensure_session(key, 100).unwrap().display_title;
        app.shared.store.set_session_busy(key, true).unwrap();
        assert_eq!(before, app.ensure_session(key, 100).unwrap().display_title);
        app.shared.store.set_session_busy(key, false).unwrap();
        drop(app);
        let store =
            Store::open(db.path(), &[100], &super::super::tests::sample_defaults()).unwrap();
        assert_eq!(born, store.session_title_created_at(key).unwrap());
        store.reset_auto_session_title(key).unwrap();
        assert_eq!(store.get_session(key).unwrap().unwrap().session_title, None);
        store
            .set_explicit_session_title(key, "Материалы пользователя")
            .unwrap();
        store.reset_auto_session_title(key).unwrap();
        assert_eq!(
            store.explicit_session_title(key).unwrap().as_deref(),
            Some("Материалы пользователя")
        );
    }
}
