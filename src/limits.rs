use std::{
    fs,
    path::{Path, PathBuf},
    time::SystemTime,
};

use anyhow::{Context, Result};
use chrono::{Local, TimeZone};
use serde::Deserialize;

const PROGRESS_BAR_WIDTH: usize = 8;

// Retain the provider schema without exposing raw account metadata in summaries.
#[allow(dead_code)]
#[derive(Debug, Clone, Deserialize)]
pub struct LimitsSnapshot {
    #[serde(skip)]
    pub observed_at: Option<String>,
    #[serde(alias = "limitId")]
    pub limit_id: Option<String>,
    #[serde(alias = "limitName")]
    pub limit_name: Option<String>,
    pub primary: Option<RateLimitWindow>,
    pub secondary: Option<RateLimitWindow>,
    pub credits: Option<serde_json::Value>,
    #[serde(alias = "planType")]
    pub plan_type: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RateLimitWindow {
    #[serde(alias = "usedPercent")]
    pub used_percent: Option<f64>,
    #[serde(alias = "window_minutes", alias = "windowDurationMins")]
    pub window_minutes: Option<i64>,
    #[serde(alias = "resets_at", alias = "resetsAt")]
    pub resets_at: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct EventEnvelope {
    timestamp: Option<String>,
    payload: Option<EventPayload>,
}

#[derive(Debug, Deserialize)]
struct EventPayload {
    #[serde(rename = "type")]
    kind: Option<String>,
    rate_limits: Option<LimitsSnapshot>,
}

pub fn default_codex_home() -> PathBuf {
    if let Some(codex_home) = std::env::var_os("CODEX_HOME") {
        return PathBuf::from(codex_home);
    }

    #[cfg(windows)]
    if let Some(user_profile) = std::env::var_os("USERPROFILE") {
        return PathBuf::from(user_profile).join(".codex");
    }

    if let Some(home) = std::env::var_os("HOME") {
        return PathBuf::from(home).join(".codex");
    }

    PathBuf::from(".codex")
}

pub fn find_latest_limits_snapshot(codex_home: &Path) -> Result<Option<LimitsSnapshot>> {
    let mut candidates = Vec::new();
    collect_jsonl_files(&codex_home.join("sessions"), &mut candidates)?;
    collect_jsonl_files(&codex_home.join("archived_sessions"), &mut candidates)?;
    candidates.sort_by_key(|entry| std::cmp::Reverse(entry.1));

    let mut snapshots = Vec::new();
    for (path, _) in candidates.into_iter().take(200) {
        snapshots.extend(parse_snapshots_from_file(&path)?);
    }

    Ok(select_authoritative_snapshot(snapshots))
}

pub fn format_limits_summary(snapshot: &LimitsSnapshot) -> String {
    let parts: Vec<_> = [&snapshot.primary, &snapshot.secondary]
        .into_iter()
        .flatten()
        .filter_map(format_window_inline)
        .collect();
    if parts.is_empty() {
        "Данные об окнах лимитов недоступны.".to_string()
    } else {
        parts.join("\n")
    }
}

pub fn format_limits_inline(snapshot: &LimitsSnapshot) -> Option<String> {
    // Prefer the weekly window by actual duration, regardless of primary/secondary.
    let windows = [&snapshot.primary, &snapshot.secondary];
    windows
        .into_iter()
        .flatten()
        .find(|window| window.window_minutes == Some(10080))
        .or(snapshot.secondary.as_ref())
        .or(snapshot.primary.as_ref())
        .and_then(format_window_inline)
}

pub fn format_local_limits(snapshot: &LimitsSnapshot) -> String {
    let freshness = snapshot.observed_at.as_deref().unwrap_or("неизвестна");
    format!(
        "Источник: локальная история Codex (резервные данные).\nДата снимка: {freshness}; данные могут устареть.\n{}",
        format_limits_summary(snapshot)
    )
}

fn collect_jsonl_files(root: &Path, files: &mut Vec<(PathBuf, SystemTime)>) -> Result<()> {
    if !root.exists() {
        return Ok(());
    }

    for entry in fs::read_dir(root).with_context(|| format!("failed to read {}", root.display()))? {
        let entry = entry?;
        let path = entry.path();
        let metadata = entry.metadata()?;
        if metadata.is_dir() {
            collect_jsonl_files(&path, files)?;
            continue;
        }
        if path.extension().and_then(|value| value.to_str()) == Some("jsonl") {
            files.push((path, metadata.modified().unwrap_or(SystemTime::UNIX_EPOCH)));
        }
    }
    Ok(())
}

fn format_window_inline(window: &RateLimitWindow) -> Option<String> {
    let label = match window.window_minutes {
        Some(minutes) if minutes > 0 && minutes % 1440 == 0 => format!("{} дн.", minutes / 1440),
        Some(minutes) if minutes > 0 && minutes % 60 == 0 => format!("{} ч", minutes / 60),
        Some(minutes) if minutes > 0 => format!("{minutes} мин"),
        _ => "окно неизвестно".to_string(),
    };
    let usage = match window
        .used_percent
        .filter(|used| used.is_finite() && (0.0..=100.0).contains(used))
    {
        Some(used) => {
            let remaining = remaining_percent(used);
            format!(
                "{} осталось {remaining:.0}%",
                format_progress_bar(remaining)
            )
        }
        None => "остаток неизвестен".to_string(),
    };
    Some(format!(
        "📊 {label}: {usage} · сброс {}",
        format_reset(window.resets_at)
    ))
}

fn format_reset(timestamp: Option<i64>) -> String {
    timestamp
        .filter(|value| *value > 0)
        .and_then(|value| Local.timestamp_opt(value, 0).single())
        .map(|value| value.format("%d.%m.%Y %H:%M %:z").to_string())
        .unwrap_or_else(|| "неизвестен".to_string())
}

fn remaining_percent(used_percent: f64) -> f64 {
    (100.0 - used_percent).clamp(0.0, 100.0)
}

fn format_progress_bar(remaining_percent: f64) -> String {
    let filled = ((remaining_percent / 100.0) * PROGRESS_BAR_WIDTH as f64).round() as usize;
    let filled = filled.min(PROGRESS_BAR_WIDTH);
    let empty = PROGRESS_BAR_WIDTH.saturating_sub(filled);
    format!("{}{}", "█".repeat(filled), "░".repeat(empty))
}

fn parse_snapshots_from_file(path: &Path) -> Result<Vec<(Option<String>, LimitsSnapshot)>> {
    let raw = fs::read_to_string(path)
        .with_context(|| format!("failed to read limits candidate {}", path.display()))?;
    let mut snapshots = Vec::new();
    for line in raw.lines() {
        let Ok(envelope) = serde_json::from_str::<EventEnvelope>(line) else {
            continue;
        };
        let Some(payload) = envelope.payload else {
            continue;
        };
        if payload.kind.as_deref() != Some("token_count") {
            continue;
        }
        if let Some(mut snapshot) = payload.rate_limits {
            snapshot.observed_at = envelope.timestamp.clone();
            snapshots.push((envelope.timestamp, snapshot));
        }
    }
    Ok(snapshots)
}

fn select_authoritative_snapshot(
    mut snapshots: Vec<(Option<String>, LimitsSnapshot)>,
) -> Option<LimitsSnapshot> {
    snapshots.sort_by(|left, right| right.0.cmp(&left.0));
    let (_, newest_snapshot) = snapshots.first()?.clone();
    let primary_reset = newest_snapshot
        .primary
        .as_ref()
        .and_then(|window| window.resets_at);
    let secondary_reset = newest_snapshot
        .secondary
        .as_ref()
        .and_then(|window| window.resets_at);

    let same_window = snapshots
        .into_iter()
        .map(|(_, snapshot)| snapshot)
        .filter(|snapshot| {
            snapshot
                .primary
                .as_ref()
                .and_then(|window| window.resets_at)
                == primary_reset
                && snapshot
                    .secondary
                    .as_ref()
                    .and_then(|window| window.resets_at)
                    == secondary_reset
        })
        .collect::<Vec<_>>();

    Some(merge_snapshots(same_window, newest_snapshot))
}

fn merge_snapshots(snapshots: Vec<LimitsSnapshot>, fallback: LimitsSnapshot) -> LimitsSnapshot {
    if snapshots.is_empty() {
        return fallback;
    }

    let mut merged = fallback;
    merged.primary = merge_window(
        snapshots
            .iter()
            .filter_map(|snapshot| snapshot.primary.clone()),
        merged.primary.clone(),
    );
    merged.secondary = merge_window(
        snapshots
            .iter()
            .filter_map(|snapshot| snapshot.secondary.clone()),
        merged.secondary.clone(),
    );
    merged
}

fn merge_window(
    windows: impl Iterator<Item = RateLimitWindow>,
    fallback: Option<RateLimitWindow>,
) -> Option<RateLimitWindow> {
    let mut merged = fallback?;
    for window in windows {
        match (merged.used_percent, window.used_percent) {
            (Some(current), Some(next)) if next > current => merged.used_percent = Some(next),
            (None, Some(next)) => merged.used_percent = Some(next),
            _ => {}
        }
        if merged.window_minutes.is_none() {
            merged.window_minutes = window.window_minutes;
        }
        if merged.resets_at.is_none() {
            merged.resets_at = window.resets_at;
        }
    }
    Some(merged)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_limits_inline() {
        let snapshot = LimitsSnapshot {
            observed_at: None,
            limit_id: Some("codex".to_string()),
            limit_name: None,
            primary: Some(RateLimitWindow {
                used_percent: Some(12.0),
                window_minutes: Some(300),
                resets_at: Some(1_772_881_542),
            }),
            secondary: Some(RateLimitWindow {
                used_percent: Some(55.0),
                window_minutes: Some(10080),
                resets_at: Some(1_773_428_970),
            }),
            credits: None,
            plan_type: Some("plus".to_string()),
        };

        let formatted = format_limits_inline(&snapshot).unwrap();
        let lines = formatted.lines().collect::<Vec<_>>();
        assert_eq!(lines.len(), 1);
        assert!(lines[0].starts_with("📊 7 дн.: ████░░░░ осталось 45%"));

        let summary = format_limits_summary(&snapshot);
        let lines = summary.lines().collect::<Vec<_>>();
        assert_eq!(lines.len(), 2);
        assert!(lines[0].starts_with("📊 5 ч: ███████░ осталось 88%"));
        assert!(lines[1].starts_with("📊 7 дн.: ████░░░░ осталось 45%"));

        let mut missing_weekly = snapshot.clone();
        missing_weekly.secondary = None;
        assert!(
            format_limits_inline(&missing_weekly)
                .unwrap()
                .contains("5 ч")
        );

        let mut missing_weekly_usage = snapshot;
        missing_weekly_usage
            .secondary
            .as_mut()
            .unwrap()
            .used_percent = None;
        assert!(
            format_limits_inline(&missing_weekly_usage)
                .unwrap()
                .contains("остаток неизвестен")
        );
    }

    #[test]
    fn primary_weekly_only_and_missing_metadata_are_honest() {
        let weekly: LimitsSnapshot = serde_json::from_value(serde_json::json!({
            "primary":{"usedPercent":23,"windowDurationMins":10080,"resetsAt":1773410067}
        }))
        .unwrap();
        let summary = format_limits_summary(&weekly);
        assert_eq!(summary.lines().count(), 1);
        assert!(summary.contains("7 дн.") && summary.contains("осталось 77%"));
        assert!(!summary.contains("5 ч"));
        assert!(format_limits_inline(&weekly).unwrap().contains("7 дн."));
        let unknown: LimitsSnapshot =
            serde_json::from_value(serde_json::json!({"primary":{}})).unwrap();
        let summary = format_limits_summary(&unknown);
        assert!(
            summary.contains("окно неизвестно")
                && summary.contains("остаток неизвестен")
                && summary.contains("сброс неизвестен")
        );
        let empty: LimitsSnapshot = serde_json::from_str("{}").unwrap();
        assert_eq!(
            format_limits_summary(&empty),
            "Данные об окнах лимитов недоступны."
        );
        assert!(format_local_limits(&empty).contains("Дата снимка: неизвестна"));
        for (minutes, label) in [
            (45, "45 мин"),
            (120, "2 ч"),
            (1440, "1 дн."),
            (0, "окно неизвестно"),
        ] {
            let window = RateLimitWindow {
                used_percent: Some(0.0),
                window_minutes: Some(minutes),
                resets_at: None,
            };
            assert!(format_window_inline(&window).unwrap().contains(label));
        }
    }

    #[test]
    fn local_snapshot_exposes_its_observation_time_without_raw_account_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("snapshot.jsonl");
        fs::write(&file, r#"{"timestamp":"2026-12-18T18:00:00Z","payload":{"type":"token_count","rate_limits":{"primary":{"used_percent":12,"window_minutes":10080}}}}"#).unwrap();
        let snapshot = parse_snapshots_from_file(&file).unwrap().remove(0).1;
        let text = format_local_limits(&snapshot);
        assert!(
            text.contains("локальная история Codex")
                && text.contains("2026-12-18T18:00:00Z")
                && text.contains("могут устареть")
        );
        assert!(text.contains("осталось 88%"));
    }

    #[test]
    fn selects_highest_used_within_same_reset_window() {
        let low = LimitsSnapshot {
            observed_at: None,
            limit_id: Some("codex".to_string()),
            limit_name: None,
            primary: Some(RateLimitWindow {
                used_percent: Some(38.0),
                window_minutes: Some(300),
                resets_at: Some(111),
            }),
            secondary: Some(RateLimitWindow {
                used_percent: Some(81.0),
                window_minutes: Some(10080),
                resets_at: Some(222),
            }),
            credits: None,
            plan_type: Some("team".to_string()),
        };
        let high = LimitsSnapshot {
            observed_at: None,
            limit_id: Some("codex".to_string()),
            limit_name: None,
            primary: Some(RateLimitWindow {
                used_percent: Some(46.0),
                window_minutes: Some(300),
                resets_at: Some(111),
            }),
            secondary: Some(RateLimitWindow {
                used_percent: Some(84.0),
                window_minutes: Some(10080),
                resets_at: Some(222),
            }),
            credits: None,
            plan_type: Some("team".to_string()),
        };

        let selected = select_authoritative_snapshot(vec![
            (Some("2026-03-12T05:46:56Z".to_string()), low),
            (Some("2026-03-12T05:46:14Z".to_string()), high),
        ])
        .unwrap();

        assert_eq!(
            selected
                .primary
                .as_ref()
                .and_then(|window| window.used_percent),
            Some(46.0)
        );
        assert_eq!(
            selected
                .secondary
                .as_ref()
                .and_then(|window| window.used_percent),
            Some(84.0)
        );
        let formatted = format_limits_inline(&selected).unwrap();
        let lines = formatted.lines().collect::<Vec<_>>();
        assert_eq!(lines.len(), 1);
        assert!(lines[0].starts_with("📊 7 дн.: █░░░░░░░ осталось 16%"));
    }

    #[test]
    fn parses_app_server_camel_case_windows() {
        let snapshot: LimitsSnapshot = serde_json::from_value(serde_json::json!({
            "limitId": "codex",
            "primary": {
                "usedPercent": 55,
                "windowDurationMins": 300,
                "resetsAt": 1773410067
            },
            "secondary": {
                "usedPercent": 26,
                "windowDurationMins": 10080,
                "resetsAt": 1773978343
            },
            "credits": {
                "hasCredits": false,
                "unlimited": false,
                "balance": null
            },
            "planType": "team"
        }))
        .expect("parse app-server rate limits");

        assert_eq!(
            snapshot
                .primary
                .as_ref()
                .and_then(|window| window.used_percent),
            Some(55.0)
        );
        assert_eq!(
            snapshot
                .secondary
                .as_ref()
                .and_then(|window| window.used_percent),
            Some(26.0)
        );
        let formatted = format_limits_summary(&snapshot);
        assert!(formatted.contains("📊 5 ч"));
        assert!(formatted.contains("📊 7 дн."));
    }
}
