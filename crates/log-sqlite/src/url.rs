//! `system_db: sqlite:…` URLs (S3).

use std::path::PathBuf;

/// The file a `sqlite:` system DB URL names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SqliteUrl {
    /// As written: absolute, or relative to the working directory (not canonicalized).
    pub path: PathBuf,
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum SqliteUrlError {
    #[error("system_db: {0} is not a sqlite: URL")]
    NotSqlite(String),
    #[error("system_db: sqlite::memory: is not durable; give a file path")]
    Memory,
    #[error("system_db: sqlite URLs take no query parameters")]
    Query,
    #[error("system_db: `~` is not expanded in sqlite URLs; write an absolute path")]
    Tilde,
    #[error("system_db: the sqlite URL has no file path; write sqlite:///absolute/path/walle.db")]
    NoPath,
}

impl SqliteUrl {
    /// `sqlite:///abs/path` is absolute; `sqlite://rel/path` and `sqlite:rel/path` are relative
    /// to the working directory. Refuses `sqlite::memory:`, query parameters and `~`.
    pub fn parse(url: &str) -> Result<SqliteUrl, SqliteUrlError> {
        let Some(rest) = strip_scheme(url) else {
            return Err(SqliteUrlError::NotSqlite(url.to_owned()));
        };
        if rest.contains('?') {
            return Err(SqliteUrlError::Query);
        }
        let path = rest.strip_prefix("//").unwrap_or(rest);
        if path == ":memory:" {
            return Err(SqliteUrlError::Memory);
        }
        if path.starts_with('~') {
            return Err(SqliteUrlError::Tilde);
        }
        let path = PathBuf::from(path);
        if path.file_name().is_none() {
            return Err(SqliteUrlError::NoPath);
        }
        Ok(SqliteUrl { path })
    }

    /// `url` has the `sqlite:` scheme (any case); it may still be refused by [`parse`](Self::parse).
    pub fn is_sqlite(url: &str) -> bool {
        strip_scheme(url).is_some()
    }

    /// `<path>.lock`, the [data-file lock](crate::DataFileLock)'s file.
    pub fn lock_path(&self) -> PathBuf {
        let mut lock = self.path.clone().into_os_string();
        lock.push(".lock");
        PathBuf::from(lock)
    }
}

/// What follows `sqlite:`, if `url` starts with it (case-insensitive).
fn strip_scheme(url: &str) -> Option<&str> {
    const SCHEME: &str = "sqlite:";
    let head = url.get(..SCHEME.len())?;
    head.eq_ignore_ascii_case(SCHEME)
        .then(|| &url[SCHEME.len()..])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn path(url: &str) -> PathBuf {
        SqliteUrl::parse(url).unwrap().path
    }

    #[test]
    fn parses_absolute_relative_and_bare_forms() {
        assert_eq!(
            path("sqlite:///var/lib/walle/walle.db"),
            PathBuf::from("/var/lib/walle/walle.db")
        );
        assert_eq!(
            path("sqlite://data/walle.db"),
            PathBuf::from("data/walle.db")
        );
        assert_eq!(path("sqlite:data/walle.db"), PathBuf::from("data/walle.db"));
        assert_eq!(
            path("sqlite:///tmp/a b/w.db"),
            PathBuf::from("/tmp/a b/w.db")
        );
        assert_eq!(path("SQLite:///x/w.db"), PathBuf::from("/x/w.db"));
    }

    #[test]
    fn refuses_memory_and_query() {
        for url in ["sqlite::memory:", "sqlite://:memory:"] {
            let err = SqliteUrl::parse(url).unwrap_err();
            assert_eq!(err, SqliteUrlError::Memory);
            assert_eq!(
                err.to_string(),
                "system_db: sqlite::memory: is not durable; give a file path"
            );
        }
        for url in [
            "sqlite:///var/lib/walle/walle.db?mode=rwc",
            "sqlite::memory:?cache=shared",
            "sqlite:walle.db?",
        ] {
            let err = SqliteUrl::parse(url).unwrap_err();
            assert_eq!(err, SqliteUrlError::Query, "{url}");
            assert_eq!(
                err.to_string(),
                "system_db: sqlite URLs take no query parameters"
            );
        }
    }

    #[test]
    fn refuses_tilde() {
        for url in ["sqlite:~/walle.db", "sqlite://~/walle.db", "sqlite:~"] {
            let err = SqliteUrl::parse(url).unwrap_err();
            assert_eq!(err, SqliteUrlError::Tilde, "{url}");
            assert!(err.to_string().contains("write an absolute path"));
        }
    }

    #[test]
    fn refuses_other_schemes_and_empty_paths() {
        assert!(matches!(
            SqliteUrl::parse("postgres://x/y"),
            Err(SqliteUrlError::NotSqlite(_))
        ));
        for url in ["sqlite:", "sqlite://", "sqlite:///"] {
            assert_eq!(
                SqliteUrl::parse(url).unwrap_err(),
                SqliteUrlError::NoPath,
                "{url}"
            );
        }
    }

    #[test]
    fn is_sqlite_only_for_sqlite_scheme() {
        assert!(!SqliteUrl::is_sqlite("postgres://x"));
        assert!(!SqliteUrl::is_sqlite("postgresql://x"));
        assert!(!SqliteUrl::is_sqlite("sqlitex:///x"));
        assert!(!SqliteUrl::is_sqlite(""));
        assert!(SqliteUrl::is_sqlite("SQLITE:///x"));
        assert!(SqliteUrl::is_sqlite("sqlite:x"));
        assert!(SqliteUrl::is_sqlite("sqlite::memory:"));
    }

    #[test]
    fn lock_path_appends_dot_lock() {
        assert_eq!(
            SqliteUrl::parse("sqlite:///var/lib/walle/walle.db")
                .unwrap()
                .lock_path(),
            PathBuf::from("/var/lib/walle/walle.db.lock")
        );
        assert_eq!(
            SqliteUrl::parse("sqlite:walle").unwrap().lock_path(),
            PathBuf::from("walle.lock")
        );
    }
}
