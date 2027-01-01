use super::*;
use jiff::{Timestamp, civil::Time, tz::TimeZone};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Spec {
    Once {
        at: i64,
    },
    Interval {
        interval_seconds: i64,
    },
    Daily {
        local_time: String,
        timezone: String,
    },
    Weekly {
        local_time: String,
        timezone: String,
        weekday: i8,
    },
}
fn parse(v: &Value) -> Result<Spec> {
    Ok(serde_json::from_value(v.clone())?)
}
pub(super) fn next(spec: &Spec, base: i64) -> Result<Option<i64>> {
    match spec {
        Spec::Once { at } => Ok((*at > base).then_some(*at)),
        Spec::Interval { interval_seconds } => {
            ensure!(*interval_seconds >= 60, "interval must be at least 60s");
            Ok(Some(
                base.checked_add(
                    interval_seconds
                        .checked_mul(1000)
                        .ok_or_else(|| anyhow!("interval overflow"))?,
                )
                .ok_or_else(|| anyhow!("interval overflow"))?,
            ))
        }
        Spec::Daily {
            local_time,
            timezone,
        }
        | Spec::Weekly {
            local_time,
            timezone,
            ..
        } => {
            let recurring = match spec {
                Spec::Weekly { weekday, .. } => {
                    ensure!((1..=7).contains(weekday), "weekday ISO 1..7");
                    Some(*weekday)
                }
                _ => None,
            };
            let zone = TimeZone::get(timezone)?;
            let z = Timestamp::from_millisecond(base)?.to_zoned(zone.clone());
            let time: Time = local_time.parse()?;
            ensure!(
                time.second() == 0 && time.subsec_nanosecond() == 0,
                "calendar local time must use minute precision"
            );
            let mut d = z.date();
            for _ in 0..=8 {
                if recurring.is_none_or(|w| w == d.weekday().to_monday_one_offset()) {
                    let local = d.to_datetime(time);
                    let chosen = zone.to_ambiguous_zoned(local).compatible()?;
                    // For DST gaps choose the first valid minute, not the same minute after the gap.
                    let mut ts = chosen.timestamp().as_millisecond();
                    if chosen.datetime() != local {
                        while let Some(prev) = ts.checked_sub(60000) {
                            let wall = Timestamp::from_millisecond(prev)?
                                .to_zoned(zone.clone())
                                .datetime();
                            if wall < local {
                                break;
                            }
                            ts = prev;
                        }
                    }
                    if ts > base {
                        return Ok(Some(ts));
                    }
                }
                d = d.tomorrow()?;
            }
            bail!("no valid calendar occurrence")
        }
    }
}
/// Validate the stored/requested action at the business boundary. Registry and
/// native Worker permissions are revalidated by the dispatcher at launch.
pub(crate) fn normalize_effect(
    v: &Value,
    task: Option<&str>,
    revision: Option<i64>,
) -> Result<Value> {
    match s(v, "kind")? {
        "legacy" => {
            fields(v, "kind")?;
            ensure!(task.is_some(), "legacy schedules require a task");
        }
        "execute" => {
            fields(v, "kind approved_revision")?;
            ensure!(
                task.is_some()
                    && Some(n(v, "approved_revision")?) == revision
                    && revision.is_some_and(|r| r > 0),
                "execute schedule requires the approved task revision"
            );
        }
        "notify" => {
            fields(v, "kind target message")?;
            ensure!(!s(v, "message")?.trim().is_empty(), "empty notification");
            let target = &v["target"];
            match s(target, "kind")? {
                "router" => fields(target, "kind")?,
                "worker" => {
                    fields(target, "kind session_id")?;
                    ensure!(
                        task.is_some() && !s(target, "session_id")?.trim().is_empty(),
                        "a Worker notification requires an associated task and explicit session"
                    );
                }
                _ => bail!("unknown notification target"),
            }
        }
        _ => bail!("unknown schedule effect"),
    }
    Ok(v.clone())
}
pub(crate) fn current(c: Db<'_>, event: &Value) -> Result<bool> {
    if !matches!(
        opt(event, "kind"),
        Some("scheduled" | "schedule_execute" | "schedule_notify")
    ) {
        return Ok(true);
    }
    let p: Value = serde_json::from_str(s(event, "payload")?)?;
    // Natural exhaustion stops future occurrences, not an event already queued.
    // Explicit pause/stop/reschedule increments the epoch and invalidates it.
    Ok(c.query_row(
        "SELECT EXISTS(SELECT 1 FROM schedules s LEFT JOIN tasks t ON t.id=s.task_id
         WHERE s.id=?1 AND s.epoch=?2 AND s.task_id IS ?3
         AND (s.task_id IS NULL OR t.status NOT IN('done','cancelled'))
         AND (json_extract(s.action,'$.kind')!='execute' OR t.revision=json_extract(s.action,'$.approved_revision'))
         AND (json_extract(s.action,'$.kind')!='legacy' OR json_extract(t.executor,'$.kind')='agent'))",
        params![s(&p,"schedule_id")?,n(&p,"epoch")?,opt(event,"task_id")],
        |r|r.get(0)
    )?)
}
pub(super) fn toggle(
    c: Db<'_>,
    t: Option<&str>,
    sid: &str,
    epoch: i64,
    on: bool,
    now: i64,
) -> Result<Value> {
    let old = one(
        c,
        "SELECT s.spec,s.end_at,s.end_requested,s.action,t.revision,t.executor FROM schedules s LEFT JOIN tasks t ON t.id=s.task_id WHERE s.task_id IS ? AND s.id=? AND s.epoch=? AND (s.task_id IS NULL OR t.status NOT IN('done','cancelled'))",
        params![t, sid, epoch],
    )?;
    ensure!(old["end_requested"] != 1, "monitoring has ended");
    let n = if on {
        let effect = normalize_effect(
            &serde_json::from_str(s(&old, "action")?)?,
            t,
            old["revision"].as_i64(),
        )?;
        if effect["kind"] == "legacy" {
            let executor: Value = serde_json::from_str(s(&old, "executor")?)?;
            ensure!(
                executor["kind"] == "agent",
                "command task requires explicit execute schedule"
            );
        }
        let sch = parse(&serde_json::from_str(s(&old, "spec")?)?)?;
        let val = next(&sch, now)?.ok_or_else(|| anyhow!("no future check"))?;
        ensure!(
            old["end_at"].as_i64().is_none_or(|end| val <= end),
            "no future check before deadline"
        );
        Some(val)
    } else {
        None
    };
    c.execute(
        "UPDATE schedules SET enabled=?,epoch=epoch+1,next_due_at=? WHERE task_id IS ? AND id=? AND epoch=?",
        params![on, n, t, sid, epoch],
    )?;
    Ok(json!({"task_id":t,"schedule_id":sid,"epoch":epoch+1,"enabled":on,"next_due_at":n}))
}
pub(super) fn tool(c: Db<'_>, ctx: &CallContext, p: &Value) -> Result<Value> {
    let sub = opt(p, "schedule_action")
        .or_else(|| opt(p, "operation"))
        .unwrap_or("list");
    let t = opt(p, "task_id");
    ensure!(
        p["task_id"].is_null() || t.is_some_and(|id| !id.is_empty()),
        "invalid task_id"
    );
    ensure!(
        p["schedule_id"].is_null() || p["schedule_id"].as_str().is_some_and(|id| !id.is_empty()),
        "invalid schedule_id"
    );
    let sid = opt(p, "schedule_id");
    if sub == "get" {
        return one(
            c,
            "SELECT * FROM schedules WHERE (?1 IS NULL OR task_id=?1) AND id=?2",
            params![t, s(p, "schedule_id")?],
        );
    }
    if sub == "list" {
        let lim = page_size(p)?;
        let mut rows = jsonrows(
            c,
            "SELECT * FROM schedules WHERE (?1 IS NULL OR task_id=?1) AND id>?2 ORDER BY id LIMIT ?3",
            params![t, opt(p, "cursor").unwrap_or(""), lim + 1],
        )?;
        let more = rows.len() > lim as usize;
        rows.truncate(lim as usize);
        let cursor = more.then(|| rows.last().unwrap()["id"].clone());
        return Ok(json!({"schedules":rows,"next_cursor":cursor}));
    }
    let (ev, it) = tasks::authorize(c, ctx, p)?;
    if let Some(t) = t {
        tasks::valid_target(c, &ev, it.as_deref(), t)?;
    } else {
        tasks::owner_input(c, &ev)?;
        // A standalone reminder is not an accidental retarget of a task event.
        let linked:bool=c.query_row("SELECT coalesce((SELECT target_task_id FROM event_items WHERE id=?2),task_id) IS NOT NULL FROM events WHERE id=?1",params![ev,it],|r|r.get(0))?;
        ensure!(!linked, "standalone reminder differs from source task");
    }
    let rev = p["expected_revision"].as_i64();
    ensure!(
        t.is_some() == rev.is_some(),
        "expected_revision required exactly for task schedules"
    );
    // A migrated legacy operation retains its original slot. Explicit actions
    // distinguish two plans of the same time with different targets/messages.
    let creation = if p.get("schedule_effect").is_some() {
        json!([p["schedule_spec"], p["end_at"], p["schedule_effect"]]).to_string()
    } else {
        json!([p["schedule_spec"], p["end_at"]]).to_string()
    };
    let slot = match (sub, sid) {
        ("set", None) => {
            ensure!(
                p["expected_epoch"].is_null(),
                "new schedule does not have an epoch"
            );
            creation.as_str()
        }
        (_, Some(id)) => id,
        _ => bail!("schedule_id required"),
    };
    stable(
        c,
        &key(&[
            "schedule",
            &ev,
            it.as_deref().unwrap_or(""),
            t.unwrap_or(""),
            sub,
            slot,
        ]),
        p,
        || {
            let task = if let Some(t) = t {
                Some(one(
                    c,
                    "SELECT executor FROM tasks WHERE id=? AND revision=? AND status NOT IN('done','cancelled')",
                    params![t, rev],
                )?)
            } else {
                None
            };
            let now = now_ms();
            match sub {
                "set" => {
                    let spec = &p["schedule_spec"];
                    let sch = parse(spec)?;
                    let at =
                        next(&sch, now)?.ok_or_else(|| anyhow!("first check is in the past"))?;
                    let end = p["end_at"].as_i64();
                    ensure!(end.is_none_or(|en| at <= en), "end precedes first check");
                    let old = if let Some(sid) = sid {
                        Some(one(
                            c,
                            "SELECT action FROM schedules WHERE id=? AND task_id IS ? AND epoch=?",
                            params![sid, t, n(p, "expected_epoch")?],
                        )?)
                    } else {
                        None
                    };
                    let effect = if let Some(v) = p.get("schedule_effect") {
                        v.clone()
                    } else if let Some(old) = old {
                        serde_json::from_str(s(&old, "action")?)?
                    } else {
                        json!({"kind":"legacy"})
                    };
                    let effect = normalize_effect(&effect, t, rev)?;
                    if effect["kind"] != "legacy" {
                        tasks::owner_input(c, &ev)?;
                    } else if let Some(task) = task {
                        let executor: Value = serde_json::from_str(s(&task, "executor")?)?;
                        ensure!(
                            executor["kind"] == "agent",
                            "command task requires explicit execute schedule"
                        );
                    }
                    let (schedule_id, epoch) = if let Some(sid) = sid {
                        let epoch = n(p, "expected_epoch")?;
                        ensure!(c.execute("UPDATE schedules SET spec=?,action=?,enabled=1,epoch=epoch+1,next_due_at=?,end_at=?,end_requested=0,last_outcome=NULL WHERE id=? AND task_id IS ? AND epoch=?",params![spec.to_string(),effect.to_string(),at,end,sid,t,epoch])?==1,"schedule epoch or task conflict");
                        (sid.to_owned(), epoch + 1)
                    } else {
                        let sid = id();
                        c.execute("INSERT INTO schedules(id,task_id,spec,action,enabled,epoch,next_due_at,end_at) VALUES(?,?,?,?,1,1,?,?)",params![sid,t,spec.to_string(),effect.to_string(),at,end])?;
                        (sid, 1)
                    };
                    Ok(
                        json!({"task_id":t,"schedule_id":schedule_id,"enabled":true,"epoch":epoch,"next_due_at":at}),
                    )
                }
                "pause" | "stop" | "resume" => toggle(
                    c,
                    t,
                    s(p, "schedule_id")?,
                    n(p, "expected_epoch")?,
                    sub == "resume",
                    now,
                ),
                _ => bail!("unknown schedule action"),
            }
        },
    )
}
impl Store {
    pub fn fire_due(&mut self, now: i64) -> Result<usize> {
        let tx = self.conn.transaction()?;
        let due = jsonrows(
            &tx,
            "SELECT s.*,t.revision AS task_revision,t.executor AS task_executor FROM schedules s LEFT JOIN tasks t ON t.id=s.task_id WHERE enabled=1 AND next_due_at<=?1 AND (s.task_id IS NULL OR t.status NOT IN('done','cancelled')) ORDER BY next_due_at,s.id LIMIT 100",
            [now],
        )?;
        let mut count = 0;
        for row in due {
            let sid = s(&row, "id")?;
            let t = opt(&row, "task_id");
            let mut due = n(&row, "next_due_at")?;
            let epoch = n(&row, "epoch")?;
            let v: Value = serde_json::from_str(s(&row, "spec")?)?;
            let action: Value = serde_json::from_str(s(&row, "action")?)?;
            let parsed = parse(&v)?;
            let end = row["end_at"].as_i64();
            let cutoff = now.min(end.unwrap_or(now));
            let mut missed = 0_i64;
            if due > cutoff {
                tx.execute(
                    "UPDATE schedules SET enabled=0,next_due_at=NULL WHERE id=?",
                    [sid],
                )?;
                continue;
            }
            if let Spec::Interval { interval_seconds } = parsed {
                let interval = interval_seconds
                    .checked_mul(1000)
                    .ok_or_else(|| anyhow!("interval overflow"))?;
                missed = (cutoff - due) / interval;
                due += interval * missed;
            } else if !matches!(parsed, Spec::Once { .. }) {
                while let Some(n) = next(&parsed, due)? {
                    if n > cutoff {
                        break;
                    }
                    due = n;
                    missed += 1;
                }
            }
            let mut next_due = next(&parsed, due)?.filter(|v| end.is_none_or(|e| *v <= e));
            let stale = action["kind"] == "execute"
                && action["approved_revision"] != row["task_revision"]
                || action["kind"] == "legacy"
                    && serde_json::from_str::<Value>(s(&row, "task_executor")?)?["kind"] != "agent";
            let busy = if action["kind"] == "notify" || stale {
                false
            } else {
                tx.query_row("SELECT EXISTS(SELECT 1 FROM executions x JOIN assignments a ON a.id=x.assignment_id WHERE x.task_id=?1 AND a.state!='retired' AND x.dispatch_status!='rejected' AND x.execution_status IN('queued','running','unknown') UNION ALL SELECT 1 FROM events e JOIN schedules p ON p.id=json_extract(e.payload,'$.schedule_id') AND p.epoch=json_extract(e.payload,'$.epoch') AND p.task_id=e.task_id WHERE e.task_id=?1 AND e.kind IN('scheduled','schedule_execute') AND e.state IN('pending','claimed') UNION ALL SELECT 1 FROM events e JOIN triggers g ON g.id=json_extract(e.payload,'$.trigger_id') AND g.epoch=json_extract(e.payload,'$.epoch') AND g.enabled=1 WHERE e.task_id=?1 AND e.kind='external_execute' AND e.state='pending' AND e.deleted=0 AND json_extract(g.action,'$.approved_revision')=?2)",params![t,row["task_revision"].as_i64()],|r|r.get::<_,bool>(0))?
            };
            let (kind, outcome, state, text) = if stale {
                next_due = None;
                (
                    "schedule_skipped",
                    "approval_required",
                    "handled",
                    "任务已修订，定时执行需要重新确认",
                )
            } else if busy {
                (
                    "schedule_skipped",
                    "busy",
                    "handled",
                    "任务仍在执行，跳过本轮",
                )
            } else {
                count += 1;
                match s(&action, "kind")? {
                    "legacy" => (
                        "scheduled",
                        "queued",
                        "pending",
                        "已触发定期检查，请按当前任务和授权处理",
                    ),
                    "execute" => ("schedule_execute", "queued", "pending", "定时执行已到期"),
                    "notify" => (
                        "schedule_notify",
                        "queued",
                        "pending",
                        s(&action, "message")?,
                    ),
                    _ => bail!("unknown schedule effect"),
                }
            };
            let eid = id();
            let mut payload = json!({"schedule_id":sid,"epoch":epoch,"due_at":due,"missed":missed,"late":due<now,"action":action,"task_revision":row["task_revision"]});
            if state == "handled" {
                payload["reason"] = json!(outcome);
            }
            tx.execute("INSERT INTO events(id,thread_id,direction,kind,text,payload,visibility_scope,source_key,external_event_id,source_at,received_at,task_id,priority,state) VALUES(?,?,'internal',?,?,?,'owner','scheduler',?,?,?,?,2,?)",params![eid,MAIN_THREAD,kind,text,payload.to_string(),key(&[sid,&epoch.to_string(),&due.to_string()]),due,now,t,state])?;
            tx.execute(
                "UPDATE schedules SET next_due_at=?,enabled=?,last_outcome=? WHERE id=?",
                params![next_due, next_due.is_some(), outcome, sid],
            )?;
        }
        tx.commit()?;
        Ok(count)
    }
}
