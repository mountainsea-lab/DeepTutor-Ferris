//! Runtime JSON settings service matching `deeptutor/services/config/runtime_settings.py`.
//!
//! Runtime settings live in `data/user/settings/*.json` — project-root `.env` files are
//! intentionally ignored. Explicit process environment variables remain deployment overrides
//! unless `DEEPTUTOR_IGNORE_PROCESS_OVERRIDES` is truthy.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use thiserror::Error;

pub const IGNORE_PROCESS_OVERRIDES_ENV: &str = "DEEPTUTOR_IGNORE_PROCESS_OVERRIDES";

pub const CHAT_ATTACHMENT_MAX_FILE_MB_RANGE: (u32, u32) = (1, 1024);
pub const CHAT_ATTACHMENT_MAX_TOTAL_MB_RANGE: (u32, u32) = (1, 2048);
pub const CHAT_ATTACHMENT_CHARS_RANGE: (u32, u32) = (10_000, 5_000_000);
pub const CHAT_PRIOR_IMAGE_REINJECT_RANGE: (u32, u32) = (0, 20);

#[derive(Debug, Error)]
pub enum SettingsError {
    #[error("I/O error accessing {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct WebSearchSourceFiltering {
    pub enabled: bool,
    pub blocked_domains: Vec<String>,
    pub trusted_domains: Vec<String>,
    pub content_filtering: bool,
    pub use_educational_trusted_domains: bool,
    pub use_moderation: bool,
}

impl Default for WebSearchSourceFiltering {
    fn default() -> Self {
        Self {
            enabled: true,
            blocked_domains: Vec::new(),
            trusted_domains: Vec::new(),
            content_filtering: true,
            use_educational_trusted_domains: false,
            use_moderation: false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct SecurityGuardSettings {
    pub enabled: bool,
    pub rate_limit: u32,
    pub rate_limit_window: u32,
    pub trusted_proxies: Vec<String>,
    pub exempt_ips: Vec<String>,
    pub whitelist: Vec<String>,
    pub blacklist: Vec<String>,
}

impl Default for SecurityGuardSettings {
    fn default() -> Self {
        Self {
            enabled: false,
            rate_limit: 300,
            rate_limit_window: 60,
            trusted_proxies: vec!["127.0.0.1".to_string(), "::1".to_string()],
            exempt_ips: vec!["127.0.0.1".to_string(), "::1".to_string()],
            whitelist: Vec::new(),
            blacklist: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct SystemSettings {
    pub version: u32,
    pub version_check_enabled: bool,
    pub backend_port: u16,
    pub backend_workers: u32,
    pub frontend_port: u16,
    pub next_public_api_base_external: String,
    pub next_public_api_base: String,
    pub cors_origin: String,
    pub cors_origins: Vec<String>,
    pub disable_ssl_verify: bool,
    pub chat_attachment_dir: String,
    pub sandbox_allow_subprocess: bool,
    pub capability_routing_enabled: bool,
    pub web_fetch_backend: String,
    pub llm_stream_idle_timeout_seconds: u32,
    pub web_search_source_filtering: WebSearchSourceFiltering,
    pub chat_attachment_max_file_mb: u32,
    pub chat_attachment_max_total_mb: u32,
    pub chat_attachment_max_chars_per_doc: u32,
    pub chat_attachment_max_chars_total: u32,
    pub chat_prior_image_reinject_max: u32,
    pub security_guard: SecurityGuardSettings,
    pub ssrf_protection_enabled: bool,
    pub network_synthetic_ranges: Vec<String>,
}

impl Default for SystemSettings {
    fn default() -> Self {
        Self {
            version: 1,
            version_check_enabled: true,
            backend_port: 8001,
            backend_workers: 1,
            frontend_port: 3782,
            next_public_api_base_external: String::new(),
            next_public_api_base: String::new(),
            cors_origin: String::new(),
            cors_origins: Vec::new(),
            disable_ssl_verify: false,
            chat_attachment_dir: String::new(),
            sandbox_allow_subprocess: true,
            capability_routing_enabled: false,
            web_fetch_backend: "local".to_string(),
            llm_stream_idle_timeout_seconds: 90,
            web_search_source_filtering: WebSearchSourceFiltering::default(),
            chat_attachment_max_file_mb: 20,
            chat_attachment_max_total_mb: 25,
            chat_attachment_max_chars_per_doc: 200_000,
            chat_attachment_max_chars_total: 150_000,
            chat_prior_image_reinject_max: 4,
            security_guard: SecurityGuardSettings::default(),
            ssrf_protection_enabled: true,
            network_synthetic_ranges: Vec::new(),
        }
    }
}

impl SystemSettings {
    pub fn normalize(mut self) -> Self {
        self.version = 1;
        if self.backend_port == 0 {
            self.backend_port = 8001;
        }
        if self.frontend_port == 0 {
            self.frontend_port = 3782;
        }
        self.backend_workers = self.backend_workers.max(1);
        self.llm_stream_idle_timeout_seconds = self.llm_stream_idle_timeout_seconds.clamp(10, 3600);
        self.chat_attachment_max_file_mb = self.chat_attachment_max_file_mb.clamp(
            CHAT_ATTACHMENT_MAX_FILE_MB_RANGE.0,
            CHAT_ATTACHMENT_MAX_FILE_MB_RANGE.1,
        );
        self.chat_attachment_max_total_mb = self
            .chat_attachment_max_total_mb
            .clamp(
                CHAT_ATTACHMENT_MAX_TOTAL_MB_RANGE.0,
                CHAT_ATTACHMENT_MAX_TOTAL_MB_RANGE.1,
            )
            .max(self.chat_attachment_max_file_mb);
        self.chat_attachment_max_chars_per_doc = self
            .chat_attachment_max_chars_per_doc
            .clamp(CHAT_ATTACHMENT_CHARS_RANGE.0, CHAT_ATTACHMENT_CHARS_RANGE.1);
        self.chat_attachment_max_chars_total = self
            .chat_attachment_max_chars_total
            .clamp(CHAT_ATTACHMENT_CHARS_RANGE.0, CHAT_ATTACHMENT_CHARS_RANGE.1);
        self.chat_prior_image_reinject_max = self.chat_prior_image_reinject_max.clamp(
            CHAT_PRIOR_IMAGE_REINJECT_RANGE.0,
            CHAT_PRIOR_IMAGE_REINJECT_RANGE.1,
        );
        self.cors_origin = self.cors_origin.trim().to_string();
        self.cors_origins = dedup_non_empty(self.cors_origins);
        self.network_synthetic_ranges = dedup_non_empty(self.network_synthetic_ranges);
        self.security_guard.rate_limit = self.security_guard.rate_limit.max(1);
        self.security_guard.rate_limit_window = self.security_guard.rate_limit_window.max(1);
        self
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct AuthSettings {
    pub version: u32,
    pub enabled: bool,
    pub username: String,
    pub password_hash: String,
    pub token_expire_hours: u32,
    pub cookie_secure: bool,
    pub private_login_hosts: Vec<String>,
}

impl Default for AuthSettings {
    fn default() -> Self {
        Self {
            version: 1,
            enabled: false,
            username: "admin".to_string(),
            password_hash: String::new(),
            token_expire_hours: 24,
            cookie_secure: false,
            private_login_hosts: Vec::new(),
        }
    }
}

impl AuthSettings {
    pub fn normalize(mut self) -> Self {
        self.version = 1;
        self.username = self.username.trim().to_string();
        self.password_hash = self.password_hash.trim().to_string();
        self.token_expire_hours = self.token_expire_hours.clamp(1, 24 * 365);
        self.private_login_hosts = dedup_non_empty(
            self.private_login_hosts
                .into_iter()
                .map(|h| {
                    h.trim()
                        .to_ascii_lowercase()
                        .trim_end_matches('.')
                        .to_string()
                })
                .collect(),
        );
        self
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct TurnCoordinationSettings {
    pub backend: String,
    pub redis_url: String,
    pub key_prefix: String,
    pub lease_ttl_seconds: u32,
    pub renew_interval_seconds: u32,
    pub recovery_interval_seconds: u32,
    pub stream_retention_seconds: u32,
}

impl Default for TurnCoordinationSettings {
    fn default() -> Self {
        Self {
            backend: "memory".to_string(),
            redis_url: String::new(),
            key_prefix: "deeptutor".to_string(),
            lease_ttl_seconds: 30,
            renew_interval_seconds: 10,
            recovery_interval_seconds: 10,
            stream_retention_seconds: 86_400,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct IntegrationsSettings {
    pub version: u32,
    pub pocketbase_url: String,
    pub pocketbase_port: u16,
    pub pocketbase_external_url: String,
    pub pocketbase_admin_email: String,
    pub pocketbase_admin_password: String,
    pub turn_coordination: TurnCoordinationSettings,
}

impl Default for IntegrationsSettings {
    fn default() -> Self {
        Self {
            version: 2,
            pocketbase_url: String::new(),
            pocketbase_port: 8090,
            pocketbase_external_url: String::new(),
            pocketbase_admin_email: String::new(),
            pocketbase_admin_password: String::new(),
            turn_coordination: TurnCoordinationSettings::default(),
        }
    }
}

impl IntegrationsSettings {
    pub fn normalize(mut self) -> Self {
        self.version = 2;
        self.pocketbase_url = self.pocketbase_url.trim().trim_end_matches('/').to_string();
        self.pocketbase_external_url = self
            .pocketbase_external_url
            .trim()
            .trim_end_matches('/')
            .to_string();
        if self.pocketbase_port == 0 {
            self.pocketbase_port = 8090;
        }
        if self.turn_coordination.backend.trim().is_empty() {
            self.turn_coordination.backend = "memory".to_string();
        }
        self
    }
}

/// Manages `data/user/settings/*.json` with process environment overrides and atomic writes.
#[derive(Debug, Clone)]
pub struct RuntimeSettingsService {
    settings_dir: PathBuf,
    env_override: Option<HashMap<String, String>>,
}

impl RuntimeSettingsService {
    pub fn new(settings_dir: impl Into<PathBuf>) -> Self {
        Self {
            settings_dir: settings_dir.into(),
            env_override: None,
        }
    }

    pub fn with_env(settings_dir: impl Into<PathBuf>, env: HashMap<String, String>) -> Self {
        Self {
            settings_dir: settings_dir.into(),
            env_override: Some(env),
        }
    }

    pub fn settings_dir(&self) -> &Path {
        &self.settings_dir
    }

    pub fn path_for(&self, name: &str) -> PathBuf {
        self.settings_dir.join(format!("{name}.json"))
    }

    fn env_val(&self, key: &str) -> Option<String> {
        let val = match &self.env_override {
            Some(map) => map.get(key).cloned(),
            None => std::env::var(key).ok(),
        }?;
        let trimmed = val.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        }
    }

    fn ignore_process_overrides(&self) -> bool {
        self.env_val(IGNORE_PROCESS_OVERRIDES_ENV)
            .is_some_and(|v| parse_bool(&v, false))
    }

    fn process_env_value(&self, key: &str) -> Option<String> {
        if self.ignore_process_overrides() {
            return None;
        }
        self.env_val(key)
    }

    /// Load a JSON settings file without clobbering malformed operator files.
    fn load_json_or_default<T>(&self, name: &str, default_value: T) -> T
    where
        T: Serialize + for<'de> Deserialize<'de>,
    {
        let path = self.path_for(name);
        if !path.exists() {
            return default_value;
        }
        let raw = match fs::read_to_string(&path) {
            Ok(s) => s,
            Err(err) => {
                tracing::warn!(path = %path.display(), error = %err, "Failed to read settings file; using defaults");
                return default_value;
            }
        };
        let parsed: Value = match serde_json::from_str::<Value>(&raw) {
            Ok(v) if v.is_object() => v,
            Ok(_) => {
                tracing::warn!(path = %path.display(), "Settings file is not a JSON object; preserving bytes and using defaults");
                return default_value;
            }
            Err(err) => {
                tracing::warn!(path = %path.display(), error = %err, "Settings file is invalid JSON; preserving bytes and using defaults");
                return default_value;
            }
        };
        // Merge loaded keys over serialized defaults so partial files inherit defaults cleanly.
        let mut merged = serde_json::to_value(&default_value)
            .ok()
            .and_then(|v| v.as_object().cloned())
            .unwrap_or_default();
        if let Some(loaded_obj) = parsed.as_object() {
            deep_merge_objects(&mut merged, loaded_obj);
        }
        serde_json::from_value(Value::Object(merged)).unwrap_or(default_value)
    }

    pub fn load_system(&self, include_process_overrides: bool) -> SystemSettings {
        let mut settings = self
            .load_json_or_default("system", SystemSettings::default())
            .normalize();
        if !include_process_overrides {
            return settings;
        }

        if let Some(v) = self.process_env_value("DEEPTUTOR_VERSION_CHECK_ENABLED") {
            settings.version_check_enabled = parse_bool(&v, settings.version_check_enabled);
        }
        if let Some(v) = self.process_env_value("BACKEND_PORT")
            && let Ok(port) = v.parse::<u16>()
        {
            settings.backend_port = port;
        }
        if let Some(v) = self.process_env_value("FRONTEND_PORT")
            && let Ok(port) = v.parse::<u16>()
        {
            settings.frontend_port = port;
        }
        if let Some(v) = self.process_env_value("NEXT_PUBLIC_API_BASE_EXTERNAL") {
            settings.next_public_api_base_external = v;
        }
        if let Some(v) = self.process_env_value("PUBLIC_API_BASE") {
            settings.next_public_api_base_external = v;
        }
        if let Some(v) = self.process_env_value("NEXT_PUBLIC_API_BASE") {
            settings.next_public_api_base = v;
        }
        if let Some(v) = self.process_env_value("CORS_ORIGIN") {
            settings.cors_origin = v;
        }
        if let Some(v) = self.process_env_value("CORS_ORIGINS") {
            settings.cors_origins = split_csv(&v);
        }
        if let Some(v) = self.process_env_value("DISABLE_SSL_VERIFY") {
            settings.disable_ssl_verify = parse_bool(&v, settings.disable_ssl_verify);
        }
        if let Some(v) = self.process_env_value("CHAT_ATTACHMENT_DIR") {
            settings.chat_attachment_dir = v;
        }
        if let Some(v) = self
            .process_env_value("DEEPTUTOR_BACKEND_WORKERS")
            .or_else(|| self.process_env_value("BACKEND_WORKERS"))
            && let Ok(n) = v.parse::<u32>()
        {
            settings.backend_workers = n;
        }
        if let Some(v) = self.process_env_value("DEEPTUTOR_SANDBOX_ALLOW_SUBPROCESS") {
            settings.sandbox_allow_subprocess = parse_bool(&v, settings.sandbox_allow_subprocess);
        }
        if let Some(v) = self.process_env_value("DEEPTUTOR_CAPABILITY_ROUTING_ENABLED") {
            settings.capability_routing_enabled =
                parse_bool(&v, settings.capability_routing_enabled);
        }
        if let Some(v) = self.process_env_value("DEEPTUTOR_FETCH_BACKEND") {
            settings.web_fetch_backend = v;
        }
        if let Some(v) = self.process_env_value("DEEPTUTOR_STREAM_IDLE_TIMEOUT_SECONDS")
            && let Ok(n) = v.parse::<u32>()
        {
            settings.llm_stream_idle_timeout_seconds = n;
        }
        if let Some(v) = self.process_env_value("CHAT_ATTACHMENT_MAX_FILE_MB")
            && let Ok(n) = v.parse::<u32>()
        {
            settings.chat_attachment_max_file_mb = n;
        }
        if let Some(v) = self.process_env_value("CHAT_ATTACHMENT_MAX_TOTAL_MB")
            && let Ok(n) = v.parse::<u32>()
        {
            settings.chat_attachment_max_total_mb = n;
        }
        if let Some(v) = self.process_env_value("CHAT_ATTACHMENT_MAX_CHARS_PER_DOC")
            && let Ok(n) = v.parse::<u32>()
        {
            settings.chat_attachment_max_chars_per_doc = n;
        }
        if let Some(v) = self.process_env_value("CHAT_ATTACHMENT_MAX_CHARS_TOTAL")
            && let Ok(n) = v.parse::<u32>()
        {
            settings.chat_attachment_max_chars_total = n;
        }
        if let Some(v) = self.process_env_value("CHAT_PRIOR_IMAGE_REINJECT_MAX")
            && let Ok(n) = v.parse::<u32>()
        {
            settings.chat_prior_image_reinject_max = n;
        }
        if let Some(v) = self.process_env_value("DEEPTUTOR_SSRF_PROTECTION_ENABLED") {
            settings.ssrf_protection_enabled = parse_bool(&v, settings.ssrf_protection_enabled);
        }
        let mut synthetic = Vec::new();
        for env_name in [
            "DEEPTUTOR_SSRF_SYNTHETIC_RANGES",
            "DEEPTUTOR_MCP_FAKE_IP_RANGES",
        ] {
            if let Some(raw) = self.process_env_value(env_name) {
                synthetic.extend(split_csv(&raw));
            }
        }
        if !synthetic.is_empty() {
            settings.network_synthetic_ranges = synthetic;
        }
        if let Some(v) = self.process_env_value("DEEPTUTOR_GUARD_ENABLED") {
            settings.security_guard.enabled = parse_bool(&v, settings.security_guard.enabled);
        }
        if let Some(v) = self.process_env_value("DEEPTUTOR_GUARD_RATE_LIMIT")
            && let Ok(n) = v.parse::<u32>()
        {
            settings.security_guard.rate_limit = n;
        }
        if let Some(v) = self.process_env_value("DEEPTUTOR_GUARD_RATE_LIMIT_WINDOW")
            && let Ok(n) = v.parse::<u32>()
        {
            settings.security_guard.rate_limit_window = n;
        }

        settings.normalize()
    }

    pub fn save_system(&self, settings: &SystemSettings) -> Result<SystemSettings, SettingsError> {
        let normalized = settings.clone().normalize();
        atomic_write_json(&self.path_for("system"), &normalized)?;
        Ok(normalized)
    }

    pub fn load_auth(&self, include_process_overrides: bool) -> AuthSettings {
        let mut settings = self
            .load_json_or_default("auth", AuthSettings::default())
            .normalize();
        if !include_process_overrides {
            return settings;
        }
        if let Some(v) = self
            .process_env_value("AUTH_ENABLED")
            .or_else(|| self.process_env_value("NEXT_PUBLIC_AUTH_ENABLED"))
        {
            settings.enabled = parse_bool(&v, settings.enabled);
        }
        if let Some(v) = self.process_env_value("AUTH_USERNAME") {
            settings.username = v;
        }
        if let Some(v) = self.process_env_value("AUTH_PASSWORD_HASH") {
            settings.password_hash = v;
        }
        if let Some(v) = self.process_env_value("AUTH_TOKEN_EXPIRE_HOURS")
            && let Ok(hours) = v.parse::<u32>()
        {
            settings.token_expire_hours = hours;
        }
        if let Some(v) = self.process_env_value("AUTH_COOKIE_SECURE") {
            settings.cookie_secure = parse_bool(&v, settings.cookie_secure);
        }
        if let Some(v) = self.process_env_value("AUTH_PRIVATE_LOGIN_HOSTS") {
            settings.private_login_hosts = split_csv(&v);
        }
        settings.normalize()
    }

    pub fn save_auth(&self, settings: &AuthSettings) -> Result<AuthSettings, SettingsError> {
        let normalized = settings.clone().normalize();
        atomic_write_json(&self.path_for("auth"), &normalized)?;
        Ok(normalized)
    }

    pub fn load_integrations(&self, include_process_overrides: bool) -> IntegrationsSettings {
        let mut settings = self
            .load_json_or_default("integrations", IntegrationsSettings::default())
            .normalize();
        if !include_process_overrides {
            return settings;
        }
        if let Some(v) = self.process_env_value("POCKETBASE_URL") {
            settings.pocketbase_url = v;
        }
        if let Some(v) = self.process_env_value("POCKETBASE_PORT")
            && let Ok(port) = v.parse::<u16>()
        {
            settings.pocketbase_port = port;
        }
        if let Some(v) = self.process_env_value("POCKETBASE_EXTERNAL_URL") {
            settings.pocketbase_external_url = v;
        }
        if let Some(v) = self.process_env_value("POCKETBASE_ADMIN_EMAIL") {
            settings.pocketbase_admin_email = v;
        }
        if let Some(v) = self.process_env_value("POCKETBASE_ADMIN_PASSWORD") {
            settings.pocketbase_admin_password = v;
        }
        if let Some(v) = self.process_env_value("DEEPTUTOR_TURN_COORDINATION_BACKEND") {
            settings.turn_coordination.backend = v;
        }
        if let Some(v) = self.process_env_value("DEEPTUTOR_REDIS_URL") {
            settings.turn_coordination.redis_url = v;
        }
        if let Some(v) = self.process_env_value("DEEPTUTOR_REDIS_KEY_PREFIX") {
            settings.turn_coordination.key_prefix = v;
        }
        settings.normalize()
    }
}

pub fn atomic_write_json<T: Serialize>(path: &Path, value: &T) -> Result<(), SettingsError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|source| SettingsError::Io {
            path: parent.to_path_buf(),
            source,
        })?;
    }
    let payload = serde_json::to_string_pretty(value)? + "\n";
    let tmp = path.with_extension(format!("json.tmp.{}", std::process::id()));
    fs::write(&tmp, payload).map_err(|source| SettingsError::Io {
        path: tmp.clone(),
        source,
    })?;
    // On Windows, `rename` fails if the destination exists; remove destination after writing tmp
    // or use rename fallback cleanly.
    if let Err(err) = fs::rename(&tmp, path) {
        if path.exists() {
            let _ = fs::remove_file(path);
            fs::rename(&tmp, path).map_err(|source| SettingsError::Io {
                path: path.to_path_buf(),
                source,
            })?;
        } else {
            return Err(SettingsError::Io {
                path: path.to_path_buf(),
                source: err,
            });
        }
    }
    Ok(())
}

pub fn parse_bool(raw: &str, default: bool) -> bool {
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => true,
        "0" | "false" | "no" | "off" => false,
        _ => default,
    }
}

fn split_csv(raw: &str) -> Vec<String> {
    dedup_non_empty(raw.split(',').map(|s| s.trim().to_string()).collect())
}

fn dedup_non_empty(items: Vec<String>) -> Vec<String> {
    let mut out = Vec::new();
    for item in items {
        let trimmed = item.trim().to_string();
        if !trimmed.is_empty() && !out.contains(&trimmed) {
            out.push(trimmed);
        }
    }
    out
}

fn deep_merge_objects(base: &mut Map<String, Value>, overlay: &Map<String, Value>) {
    for (key, value) in overlay {
        match (base.get_mut(key), value) {
            (Some(Value::Object(base_map)), Value::Object(overlay_map)) => {
                deep_merge_objects(base_map, overlay_map);
            }
            _ => {
                base.insert(key.clone(), value.clone());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn defaults_and_atomic_save_roundtrip() {
        let dir = tempdir().unwrap();
        let svc = RuntimeSettingsService::with_env(dir.path(), HashMap::new());

        let mut sys = svc.load_system(true);
        assert_eq!(sys.backend_port, 8001);
        assert_eq!(sys.frontend_port, 3782);
        assert!(sys.version_check_enabled);

        sys.backend_port = 9001;
        sys.chat_attachment_max_file_mb = 5000; // clamped to 1024
        sys.chat_attachment_max_total_mb = 500; // raised to match file_mb (1024)
        let saved = svc.save_system(&sys).unwrap();
        assert_eq!(saved.chat_attachment_max_file_mb, 1024);
        assert_eq!(saved.chat_attachment_max_total_mb, 1024);

        let reloaded = svc.load_system(false);
        assert_eq!(reloaded.backend_port, 9001);
        assert_eq!(reloaded.chat_attachment_max_file_mb, 1024);
    }

    #[test]
    fn env_overrides_and_ignore_flag() {
        let dir = tempdir().unwrap();
        let mut env = HashMap::new();
        env.insert("BACKEND_PORT".to_string(), "8123".to_string());
        env.insert("AUTH_ENABLED".to_string(), "true".to_string());
        env.insert("AUTH_TOKEN_EXPIRE_HOURS".to_string(), "48".to_string());
        env.insert(
            "AUTH_PRIVATE_LOGIN_HOSTS".to_string(),
            "Internal.Local., admin.example.com".to_string(),
        );

        let svc = RuntimeSettingsService::with_env(dir.path(), env.clone());
        let sys = svc.load_system(true);
        assert_eq!(sys.backend_port, 8123);

        let auth = svc.load_auth(true);
        assert!(auth.enabled);
        assert_eq!(auth.token_expire_hours, 48);
        assert_eq!(
            auth.private_login_hosts,
            vec!["internal.local", "admin.example.com"]
        );

        env.insert(IGNORE_PROCESS_OVERRIDES_ENV.to_string(), "1".to_string());
        let svc_ignored = RuntimeSettingsService::with_env(dir.path(), env);
        assert_eq!(svc_ignored.load_system(true).backend_port, 8001);
        assert!(!svc_ignored.load_auth(true).enabled);
    }

    #[test]
    fn preserves_malformed_json_file_without_overwriting() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("system.json");
        fs::write(&path, "{ not valid json").unwrap();

        let svc = RuntimeSettingsService::with_env(dir.path(), HashMap::new());
        let sys = svc.load_system(true);
        assert_eq!(sys.backend_port, 8001);
        assert_eq!(fs::read_to_string(&path).unwrap(), "{ not valid json");
    }
}
