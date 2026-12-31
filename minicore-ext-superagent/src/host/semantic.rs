//! Optional local encoder adapter within the Superagent extension, not MiniCore Host.
//! A separate low-priority CPU thread never holds the ledger across inference;
//! semantic queries scan a read-only SQLite handle.
use super::*;
use crate::knowledge::semantic;
use rusqlite::{Connection, OpenFlags};
use std::time::Instant;

impl Running {
    pub(super) fn hybrid_recall(
        &self,
        ctx: Option<&CallContext>,
        p: &Value,
        cancel: Option<&AtomicBool>,
    ) -> Result<Value> {
        let encoder = self
            .encoder
            .as_ref()
            .ok_or_else(|| anyhow!("local semantic recall is not configured"))?;
        let p = encoder.restrict_query(ctx, p)?;
        let query = field(&p, "query")?;
        ensure!(query.len() <= 512, "query too long");
        ensure!(
            p["cursor"].is_null() && (1..=40).contains(&p["limit"].as_u64().unwrap_or(10)),
            "invalid bounded hybrid request"
        );
        let texts = crate::knowledge::query_inputs(&p)?;
        let vectors = encoder.encode("query", &texts)?;
        ensure!(
            cancel.is_none_or(|f| !f.load(Ordering::Acquire))
                && !self.rpc.stopped.load(Ordering::Acquire),
            "cancelled recall"
        );
        let conn = Connection::open_with_flags(
            &self.db_path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.busy_timeout(Duration::from_secs(2))?;
        let mut result = self
            .knowledge
            .hybrid_search(&conn, ctx, &p, encoder, &vectors)?;
        // No other scopes' index counts are revealed to a delegated executor.
        if ctx.is_none_or(|c| c.role == Role::Router) {
            result["semantic_recall"] = self.semantic_status.lock().unwrap().clone();
        } else {
            result["semantic_recall"] =
                json!({"state":self.semantic_status.lock().unwrap()["state"]});
        }
        Ok(result)
    }

    pub(super) fn run_semantic_index(&self) {
        let Some(encoder) = &self.encoder else {
            return;
        };
        let reader = (|| {
            let conn = Connection::open_with_flags(
                &self.db_path,
                OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )?;
            conn.busy_timeout(Duration::from_secs(2))?;
            Ok::<_, anyhow::Error>(conn)
        })();
        let reader = match reader {
            Ok(c) => c,
            Err(e) => {
                *self.semantic_status.lock().unwrap() =
                    json!({"state":"error","error":e.to_string()});
                return;
            }
        };
        let mut after = 0;
        let mut completed = false;
        let mut last_complete = Instant::now();
        let mut sampled = Instant::now()
            .checked_sub(Duration::from_secs(10))
            .unwrap_or_else(Instant::now);
        while !self.rpc.stopped.load(Ordering::Acquire) {
            let idle = self.verified.load(Ordering::Acquire)
                && self.status.lock().unwrap()["state"] == "idle"
                && self
                    .with_store(|s| s.pending_count())
                    .is_ok_and(|count| count == 0);
            if !idle {
                thread::sleep(Duration::from_millis(250));
                continue;
            }
            if completed && last_complete.elapsed() >= Duration::from_secs(30) {
                // Revisit earlier rowids if an existing item was restored or replaced.
                after = 0;
                completed = false;
            }
            let result = (|| {
                let (next, sources, done) =
                    self.knowledge.semantic_batch(&reader, encoder, after)?;
                if !sources.is_empty() {
                    let passages = sources
                        .iter()
                        .map(semantic::Source::passage)
                        .collect::<Vec<_>>();
                    let vectors = encoder.encode("passage", &passages)?;
                    if self.rpc.stopped.load(Ordering::Acquire) {
                        return Ok::<_, anyhow::Error>(true);
                    }
                    self.with_store(|s| {
                        self.knowledge
                            .semantic_commit(&mut s.conn, encoder, sources, vectors)
                    })?;
                }
                after = next;
                if done && !completed {
                    last_complete = Instant::now();
                }
                // Counts are sampled through a read-only connection, not under the ledger writer.
                if done != completed || sampled.elapsed() >= Duration::from_secs(5) {
                    let (indexed, total) = semantic::counts(&reader, encoder)?;
                    sampled = Instant::now();
                    *self.semantic_status.lock().unwrap() = json!({"state":if done{"scan_complete"}else{"indexing"},"indexed":indexed,"source_rows":total,"model_id":encoder.model,"checked_at":crate::common::now_ms(),"note":"source_rows includes ineligible/forgotten or grounded duplicate sources; scan completion is not proof for every query"});
                }
                completed = done;
                Ok(done)
            })();
            match result {
                Ok(true) => thread::sleep(Duration::from_secs(2)),
                Ok(false) => thread::sleep(Duration::from_millis(5)),
                Err(e) => {
                    *self.semantic_status.lock().unwrap() =
                        json!({"state":"error","error":e.to_string()});
                    thread::sleep(Duration::from_secs(3));
                }
            }
        }
    }
}
