//! Optional Task metadata. Never changes commitment revisions or executor identity.
use super::*;
use std::collections::BTreeSet;
use unicode_normalization::UnicodeNormalization;

pub(super) fn normalize(value: &str) -> Result<String> {
    let tag: String = value.trim().nfkc().flat_map(char::to_lowercase).collect();
    ensure!(
        !tag.is_empty()
            && tag.chars().count() <= 64
            && !tag.chars().any(|c| c.is_whitespace() || c.is_control()),
        "tag must be 1..64 characters without spaces or controls"
    );
    Ok(tag)
}

pub(super) fn names(p: &Value, field: &str) -> Result<BTreeSet<String>> {
    let Some(value) = p.get(field) else {
        return Ok(BTreeSet::new());
    };
    let values = value
        .as_array()
        .ok_or_else(|| anyhow!("{field} must be an array"))?;
    ensure!(values.len() <= 32, "at most 32 tags per request field");
    values
        .iter()
        .map(|v| normalize(v.as_str().ok_or_else(|| anyhow!("tag must be a string"))?))
        .collect()
}

pub(super) fn read(c: Db<'_>, task: &str) -> Result<Value> {
    let mut q = c.prepare_cached("SELECT tag FROM task_tags WHERE task_id=? ORDER BY tag")?;
    let tags = q
        .query_map([task], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(json!(tags))
}

pub(super) fn add(c: Db<'_>, task: &str, tags: &BTreeSet<String>) -> Result<()> {
    if tags.is_empty() {
        return Ok(());
    }
    for tag in tags {
        c.execute(
            "INSERT INTO task_tags VALUES(?,?) ON CONFLICT DO NOTHING",
            params![task, tag],
        )?;
    }
    ensure!(
        c.query_row(
            "SELECT count(*) FROM task_tags WHERE task_id=?",
            [task],
            |r| r.get::<_, i64>(0)
        )? <= 32,
        "at most 32 tags per task"
    );
    Ok(())
}

pub(super) fn change(c: Db<'_>, ctx: &CallContext, p: &Value) -> Result<Value> {
    fields(
        p,
        "action event_id item_id operation_id scope task_ids add remove",
    )?;
    let (evt, iid) = tasks::authorize(c, ctx, p)?;
    tasks::owner_input(c, &evt)?;
    let scope = opt(p, "scope").unwrap_or(&ctx.scope);
    let mut project = None;
    if let Some(iid) = iid.as_deref() {
        let item = one(
            c,
            "SELECT scope,project_id FROM event_items WHERE id=?",
            [iid],
        )?;
        ensure!(
            opt(&item, "scope").is_none_or(|s| s == scope),
            "tag scope differs from source"
        );
        project = opt(&item, "project_id").map(str::to_owned);
    }
    let ids = p["task_ids"]
        .as_array()
        .ok_or_else(|| anyhow!("task_ids required"))?;
    ensure!(
        (1..=100).contains(&ids.len()),
        "task_ids must contain 1..100 IDs"
    );
    let ids: BTreeSet<&str> = ids
        .iter()
        .map(|v| v.as_str().ok_or_else(|| anyhow!("invalid task ID")))
        .collect::<Result<_>>()?;
    let add_tags = names(p, "add")?;
    let remove_tags = names(p, "remove")?;
    ensure!(
        !add_tags.is_empty() || !remove_tags.is_empty(),
        "tag change is empty"
    );
    ensure!(
        add_tags.is_disjoint(&remove_tags),
        "same tag cannot be added and removed"
    );
    for task in &ids {
        tasks::valid_target(c, &evt, iid.as_deref(), task)?;
        one(
            c,
            "SELECT id FROM tasks WHERE id=? AND scope=? AND (?3 IS NULL OR project_id=?3)",
            params![task, scope, project],
        )?;
    }
    // One idempotent operation per source item + batch of task IDs. Source-bound
    // retries cannot overwrite a later user classification.
    let targets = serde_json::to_string(&ids)?;
    stable(
        c,
        &key(&["task_tags", &evt, iid.as_deref().unwrap_or(""), &targets]),
        p,
        || {
            let mut rows = Vec::new();
            for task in &ids {
                for tag in &remove_tags {
                    c.execute(
                        "DELETE FROM task_tags WHERE task_id=? AND tag=?",
                        params![task, tag],
                    )?;
                }
                add(c, task, &add_tags)?;
                rows.push(json!({"task_id":task,"tags":read(c,task)?}));
            }
            Ok(json!({"rows":rows}))
        },
    )
}
