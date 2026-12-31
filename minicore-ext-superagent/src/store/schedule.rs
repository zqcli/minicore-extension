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
pub(super) fn current(c: Db<'_>, event: &Value) -> Result<bool> {
    if event["kind"] != "scheduled" {
        return Ok(true);
    }
    let p: Value = serde_json::from_str(s(event, "payload")?)?;
    Ok(c.query_row("SELECT EXISTS(SELECT 1 FROM schedules s JOIN tasks t ON t.id=s.task_id WHERE s.id=?1 AND s.epoch=?2 AND t.id=?3 AND t.status NOT IN('done','cancelled') AND (s.enabled=1 OR json_extract(s.spec,'$.mode')='once'))",params![s(&p,"schedule_id")?,n(&p,"epoch")?,s(event,"task_id")?],|r|r.get(0))?)
}
pub(super) fn toggle(c: Db<'_>, t: &str, epoch: i64, on: bool, now: i64) -> Result<Value> {
    let old = one(
        c,
        "SELECT spec,end_at,end_requested FROM schedules WHERE task_id=? AND epoch=?",
        params![t, epoch],
    )?;
    let n = if on {
        ensure!(
            old["end_requested"] != 1,
            "monitoring has ended; a new explicit schedule is required"
        );
        let v: Value = serde_json::from_str(s(&old, "spec")?)?;
        let val = next(&parse(&v)?, now)?.ok_or_else(|| anyhow!("schedule expired"))?;
        ensure!(
            old["end_at"].as_i64().is_none_or(|end| val <= end),
            "schedule expired"
        );
        Some(val)
    } else {
        None
    };
    c.execute(
        "UPDATE schedules SET enabled=?,epoch=epoch+1,next_due_at=? WHERE task_id=?",
        params![on, n, t],
    )?;
    Ok(json!({"task_id":t,"epoch":epoch+1,"enabled":on,"next_due_at":n}))
}
pub(super) fn tool(c: Db<'_>, ctx: &CallContext, p: &Value) -> Result<Value> {
    let sub = opt(p, "schedule_action")
        .or_else(|| opt(p, "operation"))
        .unwrap_or("get");
    let t = s(p, "task_id")?;
    if sub == "get" {
        return one(c, "SELECT * FROM schedules WHERE task_id=?", [t]);
    }
    let (ev, it) = tasks::authorize(c, ctx, p)?;
    let rev = n(p, "expected_revision")?;
    stable(
        c,
        &key(&["schedule", &ev, it.as_deref().unwrap_or(""), t, sub]),
        p,
        || {
            one(
                c,
                "SELECT id FROM tasks WHERE id=? AND revision=? AND status NOT IN('done','cancelled')",
                params![t, rev],
            )?;
            let now = now_ms();
            match sub {
                "set" => {
                    let spec = &p["schedule_spec"];
                    let sch = parse(spec)?;
                    let at =
                        next(&sch, now)?.ok_or_else(|| anyhow!("first check is in the past"))?;
                    let end = p["end_at"].as_i64();
                    ensure!(end.is_none_or(|en| at <= en), "end precedes first check");
                    let old: Option<i64> = c
                        .query_row("SELECT epoch FROM schedules WHERE task_id=?", [t], |r| {
                            r.get(0)
                        })
                        .optional()?;
                    ensure!(
                        old == p["expected_epoch"].as_i64(),
                        "schedule epoch conflict"
                    );
                    let epoch = old.unwrap_or(0) + 1;
                    c.execute("INSERT INTO schedules(id,task_id,spec,enabled,epoch,next_due_at,end_at) VALUES(?,?,?,1,?,?,?) ON CONFLICT(task_id) DO UPDATE SET spec=excluded.spec,enabled=1,epoch=excluded.epoch,next_due_at=excluded.next_due_at,end_at=excluded.end_at,end_requested=0",params![id(),t,spec.to_string(),epoch,at,end])?;
                    Ok(json!({"task_id":t,"enabled":true,"epoch":epoch,"next_due_at":at}))
                }
                "pause" | "stop" | "resume" => {
                    toggle(c, t, n(p, "expected_epoch")?, sub == "resume", now)
                }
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
            "SELECT s.* FROM schedules s JOIN tasks t ON t.id=s.task_id WHERE enabled=1 AND next_due_at<=?1 AND t.status NOT IN('done','cancelled') ORDER BY next_due_at LIMIT 100",
            [now],
        )?;
        let mut count = 0;
        for row in due {
            let sid = s(&row, "id")?;
            let t = s(&row, "task_id")?;
            let mut due = n(&row, "next_due_at")?;
            let epoch = n(&row, "epoch")?;
            let v: Value = serde_json::from_str(s(&row, "spec")?)?;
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
            let next_due = next(&parsed, due)?.filter(|v| end.is_none_or(|e| *v <= e));
            let busy:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM executions x JOIN assignments a ON a.id=x.assignment_id WHERE x.task_id=?1 AND a.state!='retired' AND x.dispatch_status!='rejected' AND x.execution_status IN('queued','running','unknown') UNION ALL SELECT 1 FROM events WHERE task_id=?1 AND kind='scheduled' AND state IN('pending','claimed') AND json_extract(payload,'$.epoch')=?2)",params![t,epoch],|r|r.get(0))?;
            if !busy {
                let eid = id();
                let payload = json!({"schedule_id":sid,"epoch":epoch,"due_at":due,"missed":missed,"late":due<now});
                tx.execute("INSERT INTO events(id,thread_id,direction,kind,text,payload,visibility_scope,source_key,external_event_id,source_at,received_at,task_id,priority,state) VALUES(?,?,'internal','scheduled','已触发定期检查，请按当前任务和授权处理',?,'owner','scheduler',?,?,?,?,2,'pending')",params![eid,MAIN_THREAD,payload.to_string(),key(&[sid,&epoch.to_string(),&due.to_string()]),due,now,t])?;
                count += 1;
            }
            tx.execute(
                "UPDATE schedules SET next_due_at=?,enabled=?,last_outcome=? WHERE id=?",
                params![
                    next_due,
                    next_due.is_some(),
                    if busy { "busy" } else { "queued" },
                    sid
                ],
            )?;
        }
        tx.commit()?;
        Ok(count)
    }
}
