//! Guard: sqlx keys migrations by numeric version prefix — two files sharing
//! a prefix poison every deployed DB with "previously applied but has been
//! modified" and crash-loop the service on startup (hit live on hadrian-lt
//! 2026-07-30: 0228_evm_tx_method_id_idx vs 0228_token_holders_holder_idx).
#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    #[test]
    fn migration_version_prefixes_are_unique() {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/migrations");
        let mut seen: HashMap<String, String> = HashMap::new();
        for entry in std::fs::read_dir(dir).unwrap() {
            let name = entry.unwrap().file_name().into_string().unwrap();
            if !name.ends_with(".up.sql") {
                continue;
            }
            let version = name.split('_').next().unwrap().to_string();
            if let Some(prev) = seen.insert(version.clone(), name.clone()) {
                panic!("duplicate migration version {version}: {prev} and {name}");
            }
        }
        assert!(!seen.is_empty(), "no migrations found — wrong dir?");
    }

    /// 0239, 0242 and 0243 (the creations index) are retired: a migration that builds or drops an
    /// index on `evm_tx` runs in the boot path and can block it under live traffic.
    /// `workers/creations_index.rs` owns the index now. A database that recorded them keeps their
    /// rows in `_sqlx_migrations` (`set_ignore_missing(true)` in `main` tolerates that), so the
    /// versions must never be reused for something else.
    #[test]
    fn the_creations_index_migrations_stay_retired() {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/migrations");
        for entry in std::fs::read_dir(dir).unwrap() {
            let name = entry.unwrap().file_name().into_string().unwrap();
            for v in ["0239_", "0242_", "0243_"] {
                assert!(!name.starts_with(v), "{name}: version {v} is retired, never reuse it");
            }
        }
        let main = include_str!("main.rs");
        assert!(
            main.contains("set_ignore_missing(true)"),
            "main must ignore migrations recorded in the DB but absent from the folder (retired ones)"
        );
    }

    /// From 0244 on, a migration must not build, drop or lock anything on `evm_tx`: it would run in
    /// the boot path under live traffic (ACCESS EXCLUSIVE, or a long CONCURRENTLY build). Put such
    /// work in a background task like `workers/creations_index.rs`.
    #[test]
    fn new_migrations_do_not_touch_evm_tx_ddl() {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/migrations");
        for entry in std::fs::read_dir(dir).unwrap() {
            let name = entry.unwrap().file_name().into_string().unwrap();
            if !name.ends_with(".sql") {
                continue;
            }
            let version: u32 = name.split('_').next().unwrap().parse().unwrap();
            if version < 244 {
                continue;
            }
            let sql = std::fs::read_to_string(format!("{dir}/{name}")).unwrap().to_lowercase();
            let code: String = sql
                .lines()
                .filter(|l| !l.trim_start().starts_with("--"))
                .collect::<Vec<_>>()
                .join("\n");
            let tokens: Vec<&str> = code
                .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '.'))
                .filter(|t| !t.is_empty())
                .collect();
            let on_evm_tx = tokens.iter().any(|t| *t == "evm_tx" || *t == "rome_via.evm_tx");
            let ddl = ["index", "concurrently", "alter", "truncate", "lock", "cluster", "reindex", "vacuum"];
            assert!(
                !(on_evm_tx && tokens.iter().any(|t| ddl.contains(t))),
                "{name} changes rome_via.evm_tx in the boot path; use a background task instead"
            );
        }
    }
}
