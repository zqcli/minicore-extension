//! Offline import from the exact legacy v2 ledger. No runtime compatibility layer.
use crate::{
    common::{id, now_ms},
    ipc::prepare_private_dir,
    store::Store,
};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde_json::{Value, json};
use std::{
    fs,
    path::{Path, PathBuf},
};

fn sibling(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(suffix);
    name.into()
}
fn count(c: &Connection, table: &str) -> Result<i64> {
    // All call sites use fixed internal table names.
    Ok(
        c.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
            row.get(0)
        })?,
    )
}
fn private_file(path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    }
    Ok(())
}

pub fn migrate(from: &Path, to: &Path) -> Result<()> {
    ensure!(
        from.is_absolute() && to.is_absolute() && from.is_file(),
        "absolute existing source and new destination required"
    );
    let parent = to.parent().context("destination parent required")?;
    prepare_private_dir(parent)?;
    let backup = sibling(to, ".v2.backup.sqlite3");
    let notes = sibling(to, ".notes");
    let report = sibling(to, ".migration.json");
    for p in [to, &backup, &notes, &report] {
        ensure!(
            !p.exists(),
            "migration destination already exists: {}",
            p.display()
        );
    }
    // Same lease naming as the pinned v2 implementation. Hold it throughout capture.
    let lock_path = sibling(from, ".dispatcher.lock");
    let guard = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&lock_path)?;
    guard
        .try_lock()
        .map_err(|err| anyhow::anyhow!("stop legacy backend and panel before migration: {err}"))?;
    let source = Connection::open_with_flags(from, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let version: String = source
        .query_row(
            "SELECT value FROM settings WHERE key='schema_version'",
            [],
            |r| r.get(0),
        )
        .context("not a legacy v2 ledger")?;
    ensure!(version == "2", "unsupported legacy schema version");
    for table in [
        "tasks",
        "worker_sessions",
        "assignments",
        "delegation_runs",
        "reports",
        "chat_messages",
        "task_chat_sources",
        "memory",
        "agent_direct_messages",
        "triggers",
        "pending_agent_intents",
        "thread_bindings",
        "thread_meta",
        "pruned_requests",
    ] {
        count(&source, table).with_context(|| format!("unsupported v2 shape: {table}"))?;
    }
    // Read-only VACUUM INTO makes a consistent database snapshot including committed WAL pages.
    source.execute(
        "VACUUM INTO ?",
        [backup.to_str().context("non-UTF-8 destination")?],
    )?;
    private_file(&backup)?;
    drop(source);
    let temp = tempfile::NamedTempFile::new_in(parent)?;
    let notes_stage = tempfile::tempdir_in(parent)?;
    // TempDir follows the process umask, not necessarily 0700. This is a new,
    // private staging directory that will become the authoritative notes root.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(notes_stage.path(), fs::Permissions::from_mode(0o700))?;
    }
    prepare_private_dir(notes_stage.path())?;
    let out = import(temp.path(), &backup, notes_stage.path());
    match out {
        Ok(result) => {
            // Do not overwrite any concurrently created output. The source snapshot remains intact.
            ensure!(
                !notes.exists() && !to.exists(),
                "migration output changed during import"
            );
            let staged = notes_stage.keep();
            fs::rename(staged, &notes)?;
            temp.persist_noclobber(to).map_err(|err| err.error)?;
            let mut file = fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&report)?;
            serde_json::to_writer_pretty(&mut file, &result)?;
            file.sync_all()?;
            private_file(&report)?;
            println!("{}", serde_json::to_string_pretty(&result)?);
            Ok(())
        }
        Err(err) => {
            let failed = json!({"status":"failed","message":err.to_string(),"source_backup":backup,"source_untouched":true});
            let mut file = fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&report)?;
            serde_json::to_writer_pretty(&mut file, &failed)?;
            file.sync_all()?;
            private_file(&report)?;
            Err(err.context("migration failed; original and consistent v2 backup preserved"))
        }
    }
}

fn import(out: &Path, backup: &Path, notes: &Path) -> Result<Value> {
    let mut store = Store::open(out)?;
    store.conn.execute(
        "ATTACH DATABASE ?1 AS legacy",
        [backup.to_str().context("non-UTF-8 backup path")?],
    )?;
    let tx = store.conn.transaction()?;
    tx.execute_batch(include_str!("migration_v2.sql"))?;
    let counts_before = json!({"messages":count(&tx,"legacy.chat_messages")?,"tasks":count(&tx,"legacy.tasks")?,"assignments":count(&tx,"legacy.assignments")?,"executions":count(&tx,"legacy.delegation_runs")?,"reports":count(&tx,"legacy.reports")?,"memory":count(&tx,"legacy.memory")?,"direct":count(&tx,"legacy.agent_direct_messages")?,"legacy_triggers_not_activated":count(&tx,"legacy.triggers")?,"legacy_grants_not_activated":count(&tx,"legacy.task_review_grants")?});
    let memory_summary = import_memory(&tx, notes)?;
    let questions = count(&tx, "questions")?;
    let unknowns: i64 = tx.query_row(
        "SELECT count(*) FROM executions WHERE dispatch_status='unknown'",
        [],
        |r| r.get(0),
    )?;
    let synthetic = count(&tx, "migration_missing_origins")?;
    let mut mismatch = 0_i64;
    for (old, new) in [
        ("legacy.chat_messages", "events"),
        ("legacy.tasks", "tasks"),
        ("legacy.assignments", "assignments"),
        ("legacy.delegation_runs", "executions"),
        ("legacy.reports", "reports"),
    ] {
        mismatch+=tx.query_row(&format!("SELECT count(*) FROM {old} a WHERE NOT EXISTS(SELECT 1 FROM {new} b WHERE b.id=a.id)"),[],|r|r.get::<_,i64>(0))?;
    }
    ensure!(
        mismatch == 0,
        "one or more legacy identities were not retained"
    );
    let violation: Option<String> = {
        let mut q = tx.prepare("PRAGMA foreign_key_check")?;
        let mut rows = q.query([])?;
        rows.next()?.map(|r| r.get(0)).transpose()?
    };
    ensure!(
        violation.is_none(),
        "migration produced dangling references: {violation:?}"
    );
    let counts_after = json!({"events":count(&tx,"events")?,"tasks":count(&tx,"tasks")?,"projects":count(&tx,"projects")?,"assignments":count(&tx,"assignments")?,"executions":count(&tx,"executions")?,"reports":count(&tx,"reports")?});
    ensure!(
        counts_before["tasks"] == counts_after["tasks"]
            && counts_before["reports"] == counts_after["reports"]
            && counts_before["executions"] == counts_after["executions"],
        "migration count mismatch"
    );
    let lost_links:i64=tx.query_row("SELECT count(*) FROM legacy.chat_messages a JOIN events b ON b.id=a.id WHERE (a.reply_to IS NOT NULL AND b.reply_to IS NULL) OR (a.task_id IS NOT NULL AND b.task_id IS NULL) OR (a.report_id IS NOT NULL AND b.report_id IS NULL)",[],|r|r.get(0))?;
    let result = json!({"status":"imported_review_before_switch","before":counts_before,"after":counts_after,"memory":memory_summary,"questions_requiring_review":questions,"unknown_executions":unknowns,"synthetic_origin_links":synthetic,"orphan_legacy_chat_links":lost_links,"source_snapshot":backup,"cautions":["Old pending input and direct actions are historical, not active authorizations.","Legacy active schedules and review grants are not enabled. Inspect old snapshot and re-establish explicitly.","Questions without demonstrable resolution are marked for review; no approval inferred.","Unclassified memory remains historical, not a current fact or permission.","Install by explicit configuration switch only; retain source and backup."]});
    tx.commit()?;
    // Reuse the production file reader/tokenizer, then retain the exact legacy proof reference.
    let refs = {
        let mut q = store.conn.prepare(
            "SELECT doc,heading,scope,source FROM migration_doc_sources ORDER BY doc,heading",
        )?;
        q.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?
    };
    let knowledge = crate::knowledge::Knowledge::new(notes, "suggest")?;
    let mut refreshed = std::collections::HashSet::new();
    for (doc, heading, scope, source) in refs {
        if refreshed.insert(doc.clone()) {
            knowledge.ipc(
                &mut store,
                "memory_change",
                json!({"action":"refresh_notes","doc_ref":doc,"scope":scope}),
            )?;
        }
        ensure!(
            store.conn.execute(
                "UPDATE k_sections SET source=? WHERE doc=? AND heading=?",
                params![source, doc, heading]
            )? == 1,
            "migrated knowledge section could not be indexed"
        );
    }
    store.conn.execute_batch(
        "DETACH DATABASE legacy; PRAGMA wal_checkpoint(TRUNCATE); PRAGMA journal_mode=DELETE;",
    )?;
    drop(store);
    private_file(out)?;
    Ok(result)
}

fn import_memory(c: &Connection, notes: &Path) -> Result<Value> {
    c.execute_batch(
        "CREATE TEMP TABLE migration_doc_sources(doc TEXT,heading TEXT,scope TEXT,source TEXT)",
    )?;
    let mut q=c.prepare("SELECT scope,key,value,coalesce(source,''),revision,active,updated_at FROM legacy.memory ORDER BY scope,key")?;
    let mut rows = q.query([])?;
    let (mut structured, mut historical, mut forgotten, mut documents) = (0, 0, 0, 0);
    while let Some(row) = rows.next()? {
        let old_scope: String = row.get(0)?;
        let sc = if old_scope.eq_ignore_ascii_case("global") {
            "owner"
        } else {
            &old_scope
        };
        let key: String = row.get(1)?;
        let value: String = row.get(2)?;
        let raw_source: String = row.get(3)?;
        let rev: i64 = row.get(4)?;
        let active: bool = row.get(5)?;
        let stamp: i64 = row.get(6)?;
        let source: Value = serde_json::from_str(&raw_source).unwrap_or(Value::Null);
        let eid = id();
        let source_link = source["source_message_id"].as_str();
        let existing: Option<String> = if let Some(src) = source_link {
            c.query_row("SELECT id FROM events WHERE id=?", [src], |r| r.get(0))
                .optional()?
        } else {
            None
        };
        if !active {
            // Tombstone retains exact old scope/key only, never forgotten value or raw evidence.
            c.execute("INSERT INTO k_memory(scope,key,category,value,revision,source,updated,forgotten) VALUES(?1,?2,'fact','',?3,'',?4,1)",params![sc,key,rev,stamp])?;
            forgotten += 1;
            continue;
        }
        let category = source["category"].as_str().unwrap_or("");
        let trusted_source = existing.as_deref().unwrap_or(&eid);
        if matches!(category, "fact" | "rule" | "preference") && existing.is_some() {
            c.execute(
                "INSERT INTO k_memory VALUES(?,?,?,?,?,?,?,0)",
                params![sc, key, category, value, rev, trusted_source, stamp],
            )?;
            let reference = json!(["memory", sc, key]).to_string();
            c.execute(
                "INSERT INTO k_fts VALUES(?1,'memory',?2,?3,?4)",
                params![reference, sc, stamp, format!("{key}\n{value}")],
            )?;
            structured += 1;
            continue;
        } else if matches!(category, "lesson" | "workflow" | "experience") && existing.is_some() {
            let name = if category == "workflow" {
                "WORKFLOWS.md"
            } else {
                "LESSONS.md"
            };
            let project: Option<String> = c
                .query_row(
                    "SELECT id FROM projects WHERE scope=?1 LIMIT 1",
                    [sc],
                    |r| r.get(0),
                )
                .optional()?;
            if sc == "owner" || project.is_some() {
                let relative = project.map_or(PathBuf::from(name), |p| {
                    PathBuf::from("projects").join(p).join(name)
                });
                let path = notes.join(&relative);
                fs::create_dir_all(path.parent().unwrap())?;
                use std::io::Write;
                let mut f = fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)?;
                let heading = format!("Migrated {}", eid);
                writeln!(
                    f,
                    "## {heading}\n\nLegacy key: {}\nSource: {}\n\n{}\n",
                    key.replace(['\r', '\n'], " "),
                    trusted_source,
                    value
                        .lines()
                        .map(|line| format!("> {line}"))
                        .collect::<Vec<_>>()
                        .join("\n")
                )?;
                c.execute(
                    "INSERT INTO migration_doc_sources VALUES(?,?,?,?)",
                    params![
                        relative.to_string_lossy().replace('\\', "/"),
                        heading,
                        sc,
                        trusted_source
                    ],
                )?;
                documents += 1;
                continue;
            }
        }
        // Unclassified or no safely identified project: preserve dated history instead.
        legacy_memory(
            c,
            LegacyMemory {
                event: &eid,
                scope: sc,
                key: &key,
                value: &value,
                source: &raw_source,
                reply: existing.as_deref(),
                stamp,
            },
        )?;
        historical += 1;
    }
    Ok(
        json!({"structured":structured,"historical_unclassified":historical,"forgotten_tombstones":forgotten,"markdown_sections":documents}),
    )
}
struct LegacyMemory<'a> {
    event: &'a str,
    scope: &'a str,
    key: &'a str,
    value: &'a str,
    source: &'a str,
    reply: Option<&'a str>,
    stamp: i64,
}
fn legacy_memory(c: &Connection, record: LegacyMemory<'_>) -> Result<()> {
    let LegacyMemory {
        event,
        scope,
        key,
        value,
        source,
        reply,
        stamp,
    } = record;
    let text =
        format!("Legacy unclassified memory ({scope}/{key}); historical review only:\n{value}");
    c.execute("INSERT INTO events(id,thread_id,direction,kind,text,payload,visibility_scope,source_key,received_at,reply_to,state,priority) VALUES(?1,'main','internal','legacy_memory',?2,?3,'owner','legacy_memory',?4,?5,'handled',0)",params![event,text,json!({"original_scope":scope,"key":key,"legacy_source":source,"migrated_at":now_ms()}).to_string(),stamp,reply])?;
    c.execute(
        "INSERT INTO k_fts VALUES(?1,'event','owner',?2,?3)",
        params![event, stamp, text],
    )?;
    Ok(())
}
