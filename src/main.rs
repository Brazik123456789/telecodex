mod activity_send;
mod app;
mod codex;
mod codex_history;
mod commands;
mod config;
mod conversation_control;
mod delivery;
mod dialog_control;
mod group;
mod limits;
mod models;
mod question_retention;
mod render;
mod shared_private;
mod store;
mod telegram;
mod transcribe;
mod user_input;

use anyhow::Result;
use tokio::time::{Duration, sleep};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("--broker-capabilities") {
        if args.len() != 2 {
            anyhow::bail!("Usage: telecodex --broker-capabilities");
        }
        println!(
            "{}",
            serde_json::json!({
                "protocol":"brazikai-broker", "schema":1, "batch_versions":[1],
                "material_only_controls":true, "activity_indicator":1,
                "group_material_protocols":[1], "group_material_default":0,
                "group_control_protocols":[1], "group_control_default":0,
                "shared_dialog_protocols":[1], "shared_dialog_default":0,
                "shared_private_protocols":[1], "shared_private_default":0,
                "dialog_control_protocols":[1], "dialog_control_default":0,
                "turn_settings_snapshots":[1],
                "review_settings_guard_protocols":[1], "review_settings_guard_default":0,
                "prepared_material_steer_protocols":[1], "prepared_material_steer_default":0,
                "question_protocols":[2], "question_protocol_default":1,
                "activity_send_protocols":[1], "activity_send_default":0,
                "delivery_protocols":[1], "delivery_default":0,
                "question_retention_protocols":[1], "question_retention_default":0,
                "question_retention_maintenance_stop":1,
                "conversation_catalog_protocols":[1], "conversation_catalog_default":0,
                "audio_transcription":cfg!(feature = "audio-transcription")
            })
        );
        return Ok(());
    }
    if args.get(1).map(String::as_str) == Some("--probe-native") {
        if !(args.len() == 4 || (args.len() == 5 && args[4] == "--create-thread-probes")) {
            anyhow::bail!(
                "Usage: telecodex --probe-native CODEX_BINARY CWD [--create-thread-probes]"
            );
        }
        let cwd = std::fs::canonicalize(&args[3])?;
        if !cwd.is_dir() {
            anyhow::bail!("native probe cwd must be a directory");
        }
        let result =
            codex::probe_native(std::path::Path::new(&args[2]), &cwd, args.len() == 5).await?;
        println!("{}", serde_json::to_string_pretty(&result)?);
        return Ok(());
    }
    let _ = dotenvy::dotenv();
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("telecodex=info,reqwest=warn")),
        )
        .with_target(false)
        .compact()
        .init();

    if let Some(delay_ms) = restart_delay_ms_from_env() {
        sleep(Duration::from_millis(delay_ms)).await;
    }

    let config_path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "telecodex.toml".to_string());
    let config = config::Config::load(config_path.into())?;
    let app = app::App::bootstrap(config).await?;
    app.run().await
}

fn restart_delay_ms_from_env() -> Option<u64> {
    std::env::var("TELECODEX_RESTART_DELAY_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|value| *value > 0)
}
