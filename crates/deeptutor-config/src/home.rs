//! Runtime home and directory resolution matching `deeptutor/runtime/home.py`
//! and `deeptutor/multi_user/paths.py`.

use std::path::{Path, PathBuf};

use thiserror::Error;

pub const DEEPTUTOR_HOME_ENV: &str = "DEEPTUTOR_HOME";

#[derive(Debug, Error)]
pub enum HomeError {
    #[error(
        "Invalid DeepTutor runtime home: {0}. Runtime data must live under <home>/data without nesting."
    )]
    NestedDataHome(PathBuf),
}

/// Resolve the repository root from compile-time `CARGO_MANIFEST_DIR`:
/// - Inside the monorepo (`<repo>/rust/crates/deeptutor-config`), returns `<repo>` (3 levels up).
/// - Inside an extracted standalone Rust repo (`<repo>/crates/deeptutor-config`), returns `<repo>` (2 levels up).
pub fn package_root() -> PathBuf {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    if let Some(mono_root) = manifest_dir.ancestors().nth(3)
        && (mono_root.join("pyproject.toml").is_file()
            || mono_root
                .join("deeptutor")
                .join("modules")
                .join("manifests")
                .is_dir())
    {
        return mono_root.to_path_buf();
    }
    manifest_dir
        .ancestors()
        .nth(2)
        .map(Path::to_path_buf)
        .unwrap_or(manifest_dir)
}

/// Reject runtime homes that point directly inside `<repo>/data` or `<repo>/data/user`.
pub fn validate_runtime_home(home: &Path) -> Result<(), HomeError> {
    let resolved = canonical_or_abs(home);
    let pkg = canonical_or_abs(&package_root());
    let invalid_data = pkg.join("data");
    let invalid_user = invalid_data.join("user");
    if resolved == invalid_data || resolved == invalid_user {
        return Err(HomeError::NestedDataHome(resolved));
    }
    Ok(())
}

/// Priority:
/// 1. Explicit `home` argument.
/// 2. `DEEPTUTOR_HOME` environment variable.
/// 3. Current working directory.
pub fn get_runtime_home(home: Option<&Path>) -> PathBuf {
    if let Some(explicit) = home {
        return canonical_or_abs(explicit);
    }
    if let Ok(raw) = std::env::var(DEEPTUTOR_HOME_ENV) {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return canonical_or_abs(&expand_tilde(trimmed));
        }
    }
    std::env::current_dir()
        .map(|cwd| canonical_or_abs(&cwd))
        .unwrap_or_else(|_| PathBuf::from("."))
}

pub fn get_runtime_data_root(home: Option<&Path>) -> PathBuf {
    get_runtime_home(home).join("data")
}

/// Canonical layout under `<runtime-home>/data` matching `deeptutor/multi_user/paths.py`.
#[derive(Debug, Clone)]
pub struct RuntimePaths {
    pub home: PathBuf,
    pub package_root: PathBuf,
}

impl RuntimePaths {
    pub fn from_env() -> Self {
        Self {
            home: get_runtime_home(None),
            package_root: canonical_or_abs(&package_root()),
        }
    }

    pub fn with_home(home: impl Into<PathBuf>) -> Self {
        Self {
            home: canonical_or_abs(&home.into()),
            package_root: canonical_or_abs(&package_root()),
        }
    }

    pub fn with_home_and_package_root(
        home: impl Into<PathBuf>,
        pkg_root: impl Into<PathBuf>,
    ) -> Self {
        Self {
            home: canonical_or_abs(&home.into()),
            package_root: canonical_or_abs(&pkg_root.into()),
        }
    }

    pub fn data_root(&self) -> PathBuf {
        self.home.join("data")
    }

    pub fn user_root(&self) -> PathBuf {
        self.data_root().join("user")
    }

    /// Root workspace directory for a given user (`data/` for admin, `data/users/<uid>/` for non-admin).
    pub fn user_workspace_root(&self, user_id: &str, is_admin: bool) -> PathBuf {
        if is_admin || user_id.trim().is_empty() || user_id == "local-admin" {
            self.data_root()
        } else {
            self.data_root().join("users").join(user_id.trim())
        }
    }

    /// Per-user three-layer memory root (`<workspace_root>/memory`).
    pub fn memory_dir_for_user(&self, user_id: &str, is_admin: bool) -> PathBuf {
        self.user_workspace_root(user_id, is_admin).join("memory")
    }

    /// Per-user notebook root (`<workspace_root>/user/workspace/notebook`).
    pub fn notebook_dir_for_user(&self, user_id: &str, is_admin: bool) -> PathBuf {
        self.user_workspace_root(user_id, is_admin)
            .join("user")
            .join("workspace")
            .join("notebook")
    }

    /// Per-user knowledge bases root (`<workspace_root>/knowledge_bases`).
    pub fn knowledge_bases_dir_for_user(&self, user_id: &str, is_admin: bool) -> PathBuf {
        self.user_workspace_root(user_id, is_admin)
            .join("knowledge_bases")
    }

    /// Per-user MarginNote 4 SQLite store directory (`<workspace_root>/user/marginnote4`).
    pub fn marginnote4_dir_for_user(&self, user_id: &str, is_admin: bool) -> PathBuf {
        self.user_workspace_root(user_id, is_admin)
            .join("user")
            .join("marginnote4")
    }

    /// Per-user Co-Writer workspace directory (`<workspace_root>/user/workspace/co-writer`).
    pub fn co_writer_dir_for_user(&self, user_id: &str, is_admin: bool) -> PathBuf {
        self.user_workspace_root(user_id, is_admin)
            .join("user")
            .join("workspace")
            .join("co-writer")
    }

    /// Per-user Immersive Reading workspace directory (`<workspace_root>/user/workspace/reading`).
    pub fn reading_dir_for_user(&self, user_id: &str, is_admin: bool) -> PathBuf {
        self.user_workspace_root(user_id, is_admin)
            .join("user")
            .join("workspace")
            .join("reading")
    }

    /// Per-user Book Studio directory (`<workspace_root>/user/workspace/book`).
    pub fn book_dir_for_user(&self, user_id: &str, is_admin: bool) -> PathBuf {
        self.user_workspace_root(user_id, is_admin)
            .join("user")
            .join("workspace")
            .join("book")
    }

    /// Per-user Mastery Path V2 SQLite directory (`<workspace_root>/user/workspace/learning/mastery`).
    pub fn mastery_dir_for_user(&self, user_id: &str, is_admin: bool) -> PathBuf {
        self.user_workspace_root(user_id, is_admin)
            .join("user")
            .join("workspace")
            .join("learning")
            .join("mastery")
    }

    /// Per-user Personas directory (`<workspace_root>/user/workspace/personas`).
    pub fn personas_dir_for_user(&self, user_id: &str, is_admin: bool) -> PathBuf {
        self.user_workspace_root(user_id, is_admin)
            .join("user")
            .join("workspace")
            .join("personas")
    }

    /// Per-user Skills directory (`<workspace_root>/user/workspace/skills`).
    pub fn skills_dir_for_user(&self, user_id: &str, is_admin: bool) -> PathBuf {
        self.user_workspace_root(user_id, is_admin)
            .join("user")
            .join("workspace")
            .join("skills")
    }

    /// Per-user private runtime state directory (`<workspace_root>/user/.runtime`).
    pub fn runtime_state_dir_for_user(&self, user_id: &str, is_admin: bool) -> PathBuf {
        self.user_workspace_root(user_id, is_admin)
            .join("user")
            .join(".runtime")
    }

    /// Deployment-global MCP registry config (`data/user/settings/mcp.json`).
    pub fn mcp_config_file(&self) -> PathBuf {
        self.settings_dir().join("mcp.json")
    }

    /// Deployment-global Partners root directory (`data/partners`).
    pub fn partners_dir(&self) -> PathBuf {
        self.data_root().join("partners")
    }

    pub fn settings_dir(&self) -> PathBuf {
        self.user_root().join("settings")
    }

    pub fn system_root(&self) -> PathBuf {
        self.data_root().join("system")
    }

    pub fn auth_dir(&self) -> PathBuf {
        self.system_root().join("auth")
    }

    pub fn users_file(&self) -> PathBuf {
        self.auth_dir().join("users.json")
    }

    pub fn legacy_users_file(&self) -> PathBuf {
        self.user_root().join("auth_users.json")
    }

    pub fn auth_secret_file(&self) -> PathBuf {
        self.auth_dir().join("auth_secret")
    }

    pub fn legacy_auth_secret_file(&self) -> PathBuf {
        self.user_root().join("auth_secret")
    }

    pub fn modules_state_file(&self) -> PathBuf {
        self.system_root().join("modules.json")
    }

    pub fn update_job_file(&self) -> PathBuf {
        self.system_root().join("update_job.json")
    }

    pub fn module_manifests_dir(&self) -> PathBuf {
        self.package_root
            .join("deeptutor")
            .join("modules")
            .join("manifests")
    }

    pub fn is_source_checkout(&self) -> bool {
        self.package_root.join("pyproject.toml").is_file()
            && self
                .package_root
                .join("scripts")
                .join("build_modules.py")
                .is_file()
    }
}

fn expand_tilde(raw: &str) -> PathBuf {
    if let Some(rest) = raw.strip_prefix("~/").or_else(|| raw.strip_prefix("~\\"))
        && let Some(user_home) = user_home_dir()
    {
        return user_home.join(rest);
    }
    if raw == "~"
        && let Some(user_home) = user_home_dir()
    {
        return user_home;
    }
    PathBuf::from(raw)
}

fn user_home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
}

fn canonical_or_abs(path: &Path) -> PathBuf {
    std::fs::canonicalize(path)
        .or_else(|_| std::path::absolute(path))
        .unwrap_or_else(|_| path.to_path_buf())
}
