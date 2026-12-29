use std::{
    fs,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, bail};
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    pub telegram: TelegramConfig,
    pub codex: CodexConfig,
    #[serde(default = "default_db_path")]
    pub db_path: PathBuf,
    #[serde(default)]
    pub startup_admin_ids: Vec<i64>,
    #[serde(default = "default_poll_timeout_seconds")]
    pub poll_timeout_seconds: u32,
    #[serde(default = "default_edit_debounce_ms")]
    pub edit_debounce_ms: u64,
    #[serde(default = "default_max_text_chunk")]
    pub max_text_chunk: usize,
    pub tmp_dir: Option<PathBuf>,
    #[serde(default)]
    pub background_maintenance: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TelegramConfig {
    /// Typed broker catalog reads, disabled for legacy brokers.
    #[serde(default)]
    pub conversation_catalog_v1: bool,
    #[serde(default)]
    pub conversation_catalog_provider: ConversationCatalogProvider,
    /// Explicit source workspace aliases approved by the operator for restored history.
    #[serde(default)]
    pub conversation_catalog_source_cwd_aliases: Vec<PathBuf>,
    /// Operator checkpoint: source writer has released restored threads before activation.
    #[serde(default)]
    pub conversation_catalog_attach_released: bool,
    /// Opt-in durable per-question messages and known-complete late answers.
    #[serde(default)]
    pub questions_v2: bool,
    #[serde(default)]
    pub question_retention_v1: bool,
    pub question_retention_issuer_installation: Option<String>,
    pub question_retention_issuer_worker: Option<String>,
    pub question_retention_issuer_provider: Option<String>,
    /// Opt-in for a separately qualified transport with scoped deletion support.
    #[serde(default)]
    pub activity_indicator: bool,
    /// Require qualified per-Send activity intent on a trusted broker only.
    #[serde(default)]
    pub activity_send_v1: bool,
    /// Durable output receipts from a separately qualified trusted broker.
    #[serde(default)]
    pub delivery_v1: bool,
    #[serde(default)]
    pub activity_provider: ActivityProvider,
    #[serde(default)]
    pub activity_host: ActivityHost,
    /// Accept versioned material batches only from an explicitly trusted broker.
    #[serde(default)]
    pub trusted_broker: bool,
    /// Opaque prepared-material steering; persistent trusted brokers only, opt-in.
    #[serde(default)]
    pub prepared_material_steer_v1: bool,
    #[serde(default)]
    pub group_material_v1: bool,
    #[serde(default)]
    pub group_control_v1: bool,
    pub shared_private_identity: Option<crate::shared_private::Identity>,
    /// Typed member controls and immutable effective turn settings; opt-in.
    #[serde(default)]
    pub dialog_control_v1: bool,
    pub bot_token: Option<String>,
    pub bot_token_env: Option<String>,
    pub bot_token_file: Option<PathBuf>,
    #[serde(default)]
    pub lifecycle_notifications: bool,
    #[serde(default = "default_telegram_api_base")]
    pub api_base: String,
    #[serde(default = "default_true")]
    pub use_message_drafts: bool,
    #[serde(default = "default_true")]
    pub show_unfinished_messages: bool,
    pub primary_forum_chat_id: Option<i64>,
    #[serde(default)]
    pub auto_create_topics: bool,
    #[serde(default = "default_forum_sync_topics_per_poll")]
    pub forum_sync_topics_per_poll: usize,
    pub stale_topic_days: Option<i64>,
    #[serde(default)]
    pub stale_topic_action: StaleTopicAction,
    #[serde(default)]
    pub completion_notify_usernames: Vec<String>,
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum ConversationCatalogProvider {
    #[default]
    Codex,
    Chatgpt,
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum ActivityProvider {
    #[default]
    Codex,
    Chatgpt,
    Claude,
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum ActivityHost {
    #[default]
    Local,
    Server,
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum StaleTopicAction {
    #[default]
    None,
    Close,
    Delete,
}

impl StaleTopicAction {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Close => "close",
            Self::Delete => "delete",
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct CodexConfig {
    #[serde(default = "default_codex_binary")]
    pub binary: PathBuf,
    #[serde(default)]
    pub shared_app_server: bool,
    #[serde(default)]
    pub auto_attach_latest_history: bool,
    pub default_cwd: PathBuf,
    pub default_model: Option<String>,
    pub default_reasoning_effort: Option<String>,
    #[serde(default = "default_sandbox")]
    pub default_sandbox: String,
    #[serde(default = "default_approval")]
    pub default_approval: String,
    #[serde(default = "default_search_mode")]
    pub default_search_mode: SearchMode,
    #[serde(default)]
    pub default_add_dirs: Vec<PathBuf>,
    #[serde(default)]
    pub seed_workspaces: Vec<PathBuf>,
    #[serde(default = "default_true")]
    pub import_desktop_history: bool,
    #[serde(default = "default_true")]
    pub import_cli_history: bool,
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum SearchMode {
    Disabled,
    #[default]
    Live,
    Cached,
}

impl SearchMode {
    pub fn as_codex_value(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Live => "live",
            Self::Cached => "cached",
        }
    }
}

impl Config {
    pub fn load(path: PathBuf) -> Result<Self> {
        let raw = fs::read_to_string(&path)
            .with_context(|| format!("failed to read config {}", path.display()))?;
        let mut config: Config = toml::from_str(&raw)
            .with_context(|| format!("failed to parse config {}", path.display()))?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&mut self) -> Result<()> {
        self.telegram.validate_broker_endpoint()?;
        self.telegram.retention_issuer()?;
        if !self.codex.default_cwd.is_absolute() {
            bail!("codex.default_cwd must be an absolute path");
        }
        if !self.codex.default_cwd.is_dir() {
            bail!(
                "codex.default_cwd must point to an existing directory: {}",
                self.codex.default_cwd.display()
            );
        }
        self.codex.default_cwd =
            normalize_path(fs::canonicalize(&self.codex.default_cwd).with_context(|| {
                format!(
                    "failed to canonicalize {}",
                    self.codex.default_cwd.display()
                )
            })?);

        for dir in &mut self.codex.default_add_dirs {
            if !dir.is_absolute() {
                bail!("codex.default_add_dirs entries must be absolute paths");
            }
            *dir = normalize_path(
                fs::canonicalize(&*dir)
                    .with_context(|| format!("failed to canonicalize {}", dir.display()))?,
            );
            if !dir.is_dir() {
                bail!(
                    "codex.default_add_dirs entry is not a directory: {}",
                    dir.display()
                );
            }
        }

        for workspace in &mut self.codex.seed_workspaces {
            if !workspace.is_absolute() {
                bail!("codex.seed_workspaces entries must be absolute paths");
            }
            *workspace = normalize_path(
                fs::canonicalize(&*workspace)
                    .with_context(|| format!("failed to canonicalize {}", workspace.display()))?,
            );
            if !workspace.is_dir() {
                bail!(
                    "codex.seed_workspaces entry is not a directory: {}",
                    workspace.display()
                );
            }
        }

        if let Some(tmp_dir) = &mut self.tmp_dir {
            if !tmp_dir.is_absolute() {
                bail!("tmp_dir must be an absolute path");
            }
            fs::create_dir_all(&tmp_dir)
                .with_context(|| format!("failed to create tmp_dir {}", tmp_dir.display()))?;
            *tmp_dir = normalize_path(
                fs::canonicalize(&tmp_dir)
                    .with_context(|| format!("failed to canonicalize {}", tmp_dir.display()))?,
            );
        }

        let token = self.telegram.resolve_token()?;
        if token.trim().is_empty() {
            bail!("telegram bot token is empty");
        }
        if let Some(days) = self.telegram.stale_topic_days {
            if days < 1 {
                bail!("telegram.stale_topic_days must be >= 1 when set");
            }
        }
        if self.telegram.forum_sync_topics_per_poll == 0 {
            bail!("telegram.forum_sync_topics_per_poll must be >= 1");
        }
        let mut completion_notify_usernames = Vec::new();
        for username in &self.telegram.completion_notify_usernames {
            let username = normalize_completion_notify_username(username)?;
            if !completion_notify_usernames
                .iter()
                .any(|existing: &String| existing.eq_ignore_ascii_case(&username))
            {
                completion_notify_usernames.push(username);
            }
        }
        self.telegram.completion_notify_usernames = completion_notify_usernames;

        if self.codex.binary.as_os_str().is_empty() {
            bail!("codex.binary must not be empty");
        }
        self.codex.binary = resolve_binary_path(&self.codex.binary)?;

        Ok(())
    }
}

impl TelegramConfig {
    pub(crate) fn validate_broker_endpoint(&self) -> Result<()> {
        if self.conversation_catalog_source_cwd_aliases.len() > 16
            || self
                .conversation_catalog_source_cwd_aliases
                .iter()
                .any(|p| !p.is_absolute())
        {
            bail!("conversation catalog source cwd aliases must be at most 16 absolute paths");
        }
        if let Some(identity) = &self.shared_private_identity {
            identity.validate()?;
            if !self.trusted_broker || !self.questions_v2 {
                bail!("shared private protocol requires a trusted broker and questions_v2");
            }
        }
        if self.dialog_control_v1 && (!self.trusted_broker || !self.group_control_v1) {
            bail!("dialog_control_v1 requires trusted group-control broker");
        }
        if (self.group_material_v1 || self.group_control_v1)
            && (!self.trusted_broker || !self.prepared_material_steer_v1)
        {
            bail!("group protocols require trusted prepared-material broker");
        }
        if self.prepared_material_steer_v1 && (!self.trusted_broker || self.question_retention_v1) {
            bail!("prepared_material_steer_v1 requires trusted_broker without OWN retention");
        }
        if self.conversation_catalog_v1 && !self.trusted_broker {
            bail!("conversation_catalog_v1 requires trusted_broker");
        }
        if self.conversation_catalog_attach_released && !self.conversation_catalog_v1 {
            bail!("conversation_catalog_attach_released requires conversation_catalog_v1");
        }
        if self.delivery_v1 && !self.trusted_broker {
            bail!("delivery_v1 requires trusted_broker");
        }
        if self.activity_send_v1 && (!self.trusted_broker || !self.activity_indicator) {
            bail!("activity_send_v1 requires trusted_broker and activity_indicator");
        }
        if self.trusted_broker {
            let url = reqwest::Url::parse(&self.api_base)?;
            if url.scheme() != "http"
                || !matches!(url.host_str(), Some("127.0.0.1" | "[::1]" | "::1"))
                || !url.username().is_empty()
                || url.password().is_some()
                || url.path() != "/"
                || url.query().is_some()
                || url.fragment().is_some()
            {
                bail!("trusted_broker requires a loopback HTTP api_base");
            }
        }
        Ok(())
    }

    pub fn resolve_token(&self) -> Result<String> {
        if let Some(path) = &self.bot_token_file {
            let mut options = fs::OpenOptions::new();
            options.read(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
            }
            let mut file = options
                .open(path)
                .context("failed to open telegram token file")?;
            let info = file
                .metadata()
                .context("failed to inspect telegram token file")?;
            if !info.is_file() || info.len() > 4096 {
                bail!("telegram token file must be a small regular file");
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                if info.mode() & 0o077 != 0 || info.uid() != unsafe { libc::geteuid() } {
                    bail!("telegram token file must be owner-only");
                }
            }
            let mut token = String::new();
            use std::io::Read;
            file.by_ref()
                .take(4097)
                .read_to_string(&mut token)
                .context("failed to read telegram token file")?;
            if token.len() > 4096
                || token.trim().is_empty()
                || token.trim().chars().any(char::is_whitespace)
            {
                bail!("telegram token file must contain one nonempty token");
            }
            return Ok(token.trim().to_string());
        }
        if let Some(token) = &self.bot_token {
            return Ok(token.clone());
        }
        if let Some(env_name) = &self.bot_token_env {
            return std::env::var(env_name)
                .with_context(|| format!("failed to read telegram token from env {env_name}"));
        }
        bail!("configure telegram.bot_token_file, telegram.bot_token or telegram.bot_token_env")
    }
}

fn default_db_path() -> PathBuf {
    PathBuf::from("telecodex.sqlite3")
}

fn default_poll_timeout_seconds() -> u32 {
    30
}

fn default_edit_debounce_ms() -> u64 {
    900
}

fn default_max_text_chunk() -> usize {
    3500
}

fn default_telegram_api_base() -> String {
    "https://api.telegram.org".to_string()
}

fn default_true() -> bool {
    true
}

fn default_forum_sync_topics_per_poll() -> usize {
    2
}

fn default_codex_binary() -> PathBuf {
    PathBuf::from("codex")
}

fn default_sandbox() -> String {
    "workspace-write".to_string()
}

fn default_approval() -> String {
    "never".to_string()
}

fn default_search_mode() -> SearchMode {
    SearchMode::Live
}

fn normalize_completion_notify_username(input: &str) -> Result<String> {
    let username = input.trim().trim_start_matches('@');
    if username.is_empty() {
        bail!("telegram.completion_notify_usernames entries must not be empty");
    }
    if !(5..=32).contains(&username.len()) {
        bail!(
            "telegram.completion_notify_usernames entry `{}` must be 5..=32 characters",
            input
        );
    }
    if !username
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    {
        bail!(
            "telegram.completion_notify_usernames entry `{}` must contain only letters, digits, or underscores",
            input
        );
    }
    Ok(format!("@{username}"))
}

fn resolve_binary_path(input: &Path) -> Result<PathBuf> {
    if input.is_absolute() {
        if input.is_file() {
            return Ok(normalize_binary_path(input.to_path_buf()));
        }
        bail!("codex binary does not exist: {}", input.display());
    }

    let candidates = command_candidates(input);
    for dir in std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default()) {
        for candidate in &candidates {
            let joined = dir.join(candidate);
            if joined.is_file() {
                return Ok(normalize_binary_path(joined));
            }
        }
    }

    #[cfg(windows)]
    {
        if let Some(appdata) = std::env::var_os("APPDATA") {
            let npm_dir = PathBuf::from(appdata).join("npm");
            for candidate in &candidates {
                let joined = npm_dir.join(candidate);
                if joined.is_file() {
                    return Ok(normalize_binary_path(joined));
                }
            }
        }
    }

    bail!(
        "failed to resolve executable `{}` from PATH",
        input.display()
    )
}

fn command_candidates(input: &Path) -> Vec<PathBuf> {
    #[cfg(windows)]
    {
        let mut candidates = Vec::new();
        let stem = input.as_os_str().to_string_lossy();
        if !stem.contains('.') {
            for ext in [".cmd", ".exe", ".bat"] {
                candidates.push(PathBuf::from(format!("{stem}{ext}")));
            }
        }
        candidates.push(input.to_path_buf());
        candidates
    }
    #[cfg(not(windows))]
    {
        vec![input.to_path_buf()]
    }
}

fn normalize_path(path: PathBuf) -> PathBuf {
    #[cfg(windows)]
    {
        let raw = path.as_os_str().to_string_lossy();
        if let Some(rest) = raw.strip_prefix(r"\\?\UNC\") {
            return PathBuf::from(format!(r"\\{rest}"));
        }
        if let Some(rest) = raw.strip_prefix(r"\\?\") {
            return PathBuf::from(rest);
        }
    }
    path
}

fn normalize_binary_path(path: PathBuf) -> PathBuf {
    #[cfg(windows)]
    {
        let normalized = normalize_path(path);
        let file_name = normalized
            .file_name()
            .and_then(|value| value.to_str())
            .map(|value| value.to_ascii_lowercase());
        if matches!(file_name.as_deref(), Some("codex.cmd" | "codex.bat")) {
            if let Some(exe) = find_vendored_codex_exe(&normalized) {
                return exe;
            }
        }
        return normalized;
    }

    #[allow(unreachable_code)]
    normalize_path(path)
}

#[cfg(windows)]
fn find_vendored_codex_exe(wrapper_path: &Path) -> Option<PathBuf> {
    let npm_dir = wrapper_path.parent()?;
    let candidate = npm_dir
        .join("node_modules")
        .join("@openai")
        .join("codex")
        .join("node_modules")
        .join("@openai")
        .join("codex-win32-x64")
        .join("vendor")
        .join("x86_64-pc-windows-msvc")
        .join("codex")
        .join("codex.exe");
    if candidate.is_file() {
        Some(normalize_path(candidate))
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delivery_v1_is_default_off_and_requires_explicit_loopback_trust() {
        let legacy: TelegramConfig = toml::from_str("bot_token='synthetic'").unwrap();
        assert!(!legacy.delivery_v1);
        for (trusted, url, accepted) in [
            (false, "http://127.0.0.1:2999", false),
            (true, "https://example.invalid", false),
            (true, "http://127.0.0.1:2999", true),
        ] {
            let config:TelegramConfig=toml::from_str(&format!("bot_token='synthetic'\ndelivery_v1=true\ntrusted_broker={trusted}\napi_base='{url}'")).unwrap();
            assert_eq!(config.validate_broker_endpoint().is_ok(), accepted);
        }
    }

    #[test]
    fn activity_send_v1_requires_explicit_trusted_activity_profile() {
        let base =
            "bot_token='synthetic'\napi_base='http://127.0.0.1:2999'\nactivity_send_v1=true\n";
        for (trusted, activity, accepted) in [
            (false, true, false),
            (true, false, false),
            (true, true, true),
        ] {
            let config: TelegramConfig = toml::from_str(&format!(
                "{base}trusted_broker={trusted}\nactivity_indicator={activity}\n"
            ))
            .unwrap();
            assert_eq!(config.validate_broker_endpoint().is_ok(), accepted);
        }
        let legacy: TelegramConfig = toml::from_str("bot_token='synthetic'").unwrap();
        assert!(!legacy.activity_send_v1);
    }

    #[test]
    fn portable_defaults_require_explicit_auxiliary_opt_in() {
        let config: Config =
            toml::from_str("[telegram]\nbot_token = 'synthetic'\n[codex]\ndefault_cwd = '/tmp'\n")
                .unwrap();
        assert!(!config.background_maintenance);
        assert!(!config.telegram.lifecycle_notifications);
        assert!(!config.codex.auto_attach_latest_history);
        assert!(!config.codex.shared_app_server);
        assert_eq!(config.codex.default_search_mode, SearchMode::Live);
        for (value, expected) in [
            ("disabled", SearchMode::Disabled),
            ("cached", SearchMode::Cached),
        ] {
            let raw = format!(
                "[telegram]\nbot_token = 'synthetic'\n[codex]\ndefault_cwd = '/tmp'\ndefault_search_mode = '{value}'\n"
            );
            let explicit: Config = toml::from_str(&raw).unwrap();
            assert_eq!(explicit.codex.default_search_mode, expected);
        }
    }

    #[cfg(unix)]
    #[test]
    fn token_file_is_private_regular_bounded_and_never_blocks_on_fifo() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bot.token");
        let config_for = |path: &Path| {
            let mut config: TelegramConfig = toml::from_str("bot_token = 'fallback'").unwrap();
            config.bot_token_file = Some(path.to_path_buf());
            config
        };
        fs::write(&path, "synthetic-token\n").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(
            config_for(&path).resolve_token().unwrap(),
            "synthetic-token"
        );
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(config_for(&path).resolve_token().is_err());
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        let link = dir.path().join("link");
        symlink(&path, &link).unwrap();
        assert!(config_for(&link).resolve_token().is_err());
        for invalid in ["".to_string(), "two tokens".to_string(), "x".repeat(4097)] {
            fs::write(&path, invalid).unwrap();
            assert!(config_for(&path).resolve_token().is_err());
        }
        let fifo = dir.path().join("fifo");
        let raw = std::ffi::CString::new(fifo.as_os_str().as_encoded_bytes()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(raw.as_ptr(), 0o600) }, 0);
        let start = std::time::Instant::now();
        assert!(config_for(&fifo).resolve_token().is_err());
        assert!(start.elapsed() < std::time::Duration::from_secs(1));
        assert!(config_for(dir.path()).resolve_token().is_err());
        assert!(
            config_for(&dir.path().join("missing"))
                .resolve_token()
                .is_err()
        );
    }

    #[test]
    fn normalizes_completion_notify_usernames() {
        assert_eq!(
            normalize_completion_notify_username(" sample_user ")
                .unwrap()
                .as_str(),
            "@sample_user"
        );
        assert_eq!(
            normalize_completion_notify_username("@sample_user")
                .unwrap()
                .as_str(),
            "@sample_user"
        );
    }

    #[test]
    fn rejects_invalid_completion_notify_usernames() {
        assert!(normalize_completion_notify_username("@bad-name").is_err());
        assert!(normalize_completion_notify_username("@abc").is_err());
    }
}

#[cfg(test)]
mod broker_config_tests {
    use super::*;
    #[test]
    fn prepared_steer_is_opt_in_and_disallows_retention_transport() {
        let legacy: TelegramConfig = toml::from_str("").unwrap();
        assert!(!legacy.prepared_material_steer_v1);
        for (extra, accepted) in [
            ("", false),
            ("trusted_broker=true", true),
            ("trusted_broker=true\nquestion_retention_v1=true", false),
        ] {
            let config: TelegramConfig = toml::from_str(&format!(
                "prepared_material_steer_v1=true\napi_base=\"http://127.0.0.1:19000\"\n{extra}"
            ))
            .unwrap();
            assert_eq!(config.validate_broker_endpoint().is_ok(), accepted);
        }
    }
    #[test]
    fn question_retention_is_default_off_and_requires_pinned_private_configuration() {
        let legacy: TelegramConfig = toml::from_str("questions_v2=true").unwrap();
        assert!(legacy.retention_issuer().unwrap().is_none());
        for config in [
            "question_retention_v1=true",
            "question_retention_v1=true\nquestions_v2=true\ntrusted_broker=true",
        ] {
            let value: TelegramConfig = toml::from_str(config).unwrap();
            assert!(value.retention_issuer().is_err());
        }
        let value:TelegramConfig=toml::from_str("question_retention_v1=true\nquestions_v2=true\ntrusted_broker=true\nquestion_retention_issuer_installation='fixture'\nquestion_retention_issuer_worker='own-worker'\nquestion_retention_issuer_provider='codex'").unwrap();
        assert_eq!(
            value.retention_issuer().unwrap().unwrap().worker,
            "own-worker"
        );
    }
    #[test]
    fn trusted_broker_requires_an_explicit_loopback_endpoint() {
        for endpoint in [
            "https://api.telegram.org",
            "http://example.test",
            "http://localhost",
            "http://user@127.0.0.1",
            "http://127.0.0.1/other",
            "http://127.0.0.1/?q=1",
        ] {
            let config: TelegramConfig =
                toml::from_str(&format!("trusted_broker=true\napi_base={endpoint:?}")).unwrap();
            assert!(config.validate_broker_endpoint().is_err(), "{endpoint}");
        }
        for endpoint in ["http://127.0.0.1:21555", "http://[::1]:21555"] {
            let config: TelegramConfig =
                toml::from_str(&format!("trusted_broker=true\napi_base={endpoint:?}")).unwrap();
            config.validate_broker_endpoint().unwrap();
        }
        let config: TelegramConfig = toml::from_str("api_base='https://api.telegram.org'").unwrap();
        assert!(!config.trusted_broker);
        config.validate_broker_endpoint().unwrap();
    }
}

impl TelegramConfig {
    pub fn retention_issuer(&self) -> Result<Option<crate::question_retention::Issuer>> {
        if !self.question_retention_v1 {
            return Ok(None);
        }
        if !self.trusted_broker || !self.questions_v2 {
            bail!("question_retention_v1 requires trusted_broker and questions_v2");
        }
        let installation = self
            .question_retention_issuer_installation
            .clone()
            .filter(|v| !v.is_empty() && v.len() <= 256)
            .context("retention issuer installation must be pinned")?;
        let worker = self
            .question_retention_issuer_worker
            .clone()
            .filter(|v| !v.is_empty() && v.len() <= 256)
            .context("retention issuer worker must be pinned")?;
        if self.question_retention_issuer_provider.as_deref() != Some("codex") {
            bail!("retention issuer provider must be pinned to codex");
        }
        Ok(Some(crate::question_retention::Issuer {
            installation,
            worker,
            provider: "codex".into(),
        }))
    }
}
