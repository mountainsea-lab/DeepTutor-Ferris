//! Cross-process exclusive migration lock compatible with
//! `deeptutor/services/session/migration_lock.py` (`<db_name>.migrate.lock`).

use std::fs::{File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};

/// RAII guard holding an OS-level exclusive lock on `<db_path>.migrate.lock`.
pub struct MigrationLockGuard {
    file: File,
}

impl Drop for MigrationLockGuard {
    fn drop(&mut self) {
        let _ = self.file.unlock();
    }
}

pub fn lock_path_for_db(db_path: &Path) -> PathBuf {
    let name = db_path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("chat_history.db");
    db_path.with_file_name(format!("{name}.migrate.lock"))
}

pub fn acquire_migration_lock(db_path: &Path) -> io::Result<MigrationLockGuard> {
    if let Some(parent) = db_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let lock_path = lock_path_for_db(db_path);
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(lock_path)?;
    file.lock()?;
    Ok(MigrationLockGuard { file })
}
