//! Optional local semantic candidates. Durable vectors are a disposable index of verified sources;
//! no model prompt, source text, or answer is stored here.
use super::*;
use std::{
    io::{BufRead, BufReader, Read, Write},
    process::{Child, Command, Stdio},
    sync::mpsc,
    thread,
    time::Duration,
};

pub const DIM: usize = 384;
pub const BATCH: usize = 48;
const MAX_REPLY: usize = 1 << 20;

pub struct Encoder {
    pub model: String,
    pub scopes: Vec<String>,
    command: PathBuf,
    args: Vec<String>,
    process: Mutex<Option<Process>>,
}

struct Process {
    child: Child,
    send: mpsc::SyncSender<Vec<u8>>,
    recv: mpsc::Receiver<Result<Vec<u8>>>,
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Process {
    fn start(command: &Path, args: &[String]) -> Result<Self> {
        let mut cmd = Command::new(command);
        // The explicitly configured local executable gets no inherited provider API credentials.
        cmd.args(args)
            .env_clear()
            .env("HF_HUB_OFFLINE", "1")
            .env("TRANSFORMERS_OFFLINE", "1")
            .env("TOKENIZERS_PARALLELISM", "false")
            .env("OPENBLAS_NUM_THREADS", "1")
            .env("OMP_NUM_THREADS", "2")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        #[cfg(windows)]
        if let Some(root) = std::env::var_os("SYSTEMROOT") {
            cmd.env("SYSTEMROOT", root);
        }
        let mut child = cmd.spawn()?;
        let mut stdin = child.stdin.take().expect("piped stdin");
        let stdout = child.stdout.take().expect("piped stdout");
        let (send, requests) = mpsc::sync_channel::<Vec<u8>>(1);
        let (replies, recv) = mpsc::sync_channel(1);
        thread::spawn(move || {
            for request in requests {
                if stdin
                    .write_all(&request)
                    .and_then(|_| stdin.flush())
                    .is_err()
                {
                    break;
                }
            }
        });
        thread::spawn(move || {
            let mut input = BufReader::new(stdout);
            loop {
                let mut bytes = Vec::new();
                let result = input
                    .by_ref()
                    .take((MAX_REPLY + 1) as u64)
                    .read_until(b'\n', &mut bytes);
                let result = result.map_err(anyhow::Error::from).and_then(|n| {
                    ensure!(
                        n != 0 && n <= MAX_REPLY && bytes.last() == Some(&b'\n'),
                        "invalid encoder frame"
                    );
                    Ok(bytes)
                });
                let stop = result.is_err();
                if replies.send(result).is_err() || stop {
                    break;
                }
            }
        });
        Ok(Self { child, send, recv })
    }

    fn request(&self, kind: &str, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        let mut line = serde_json::to_vec(&json!({"kind":kind,"texts":texts}))?;
        ensure!(line.len() <= 512 * 1024, "encoder batch too large");
        line.push(b'\n');
        self.send
            .try_send(line)
            .map_err(|_| anyhow!("encoder input unavailable"))?;
        let response = self
            .recv
            .recv_timeout(Duration::from_secs(30))
            .map_err(|_| anyhow!("local encoder did not return a bounded response"))??;
        let v: Value = serde_json::from_slice(&response)?;
        let vectors: Vec<Vec<f32>> = serde_json::from_value(v["vectors"].clone())
            .map_err(|_| anyhow!("encoder failed or returned an invalid vector frame"))?;
        ensure!(
            vectors.len() == texts.len(),
            "encoder response count mismatch"
        );
        for vector in &vectors {
            ensure!(
                vector.len() == DIM && vector.iter().all(|x| x.is_finite()),
                "invalid embedding dimensions"
            );
            let norm = vector.iter().map(|x| x * x).sum::<f32>();
            ensure!(
                (0.95..=1.05).contains(&norm),
                "encoder must return L2 normalized vectors"
            );
        }
        Ok(vectors)
    }
}

impl Encoder {
    pub fn from_settings(v: &Value) -> Result<Option<Self>> {
        if v.is_null() {
            return Ok(None);
        }
        let command = PathBuf::from(s(v, "command")?);
        ensure!(
            command.is_absolute() && command.is_file(),
            "semantic encoder must be an absolute local executable"
        );
        let model = s(v, "model_id")?.to_owned();
        ensure!(model.len() <= 256, "invalid semantic model identifier");
        let args = v["args"]
            .as_array()
            .ok_or_else(|| anyhow!("semantic encoder arguments required"))?
            .iter()
            .map(|x| {
                x.as_str()
                    .map(str::to_owned)
                    .ok_or_else(|| anyhow!("invalid encoder argument"))
            })
            .collect::<Result<Vec<_>>>()?;
        ensure!(
            args.len() <= 16 && args.iter().all(|x| x.len() <= 4096),
            "too many encoder arguments"
        );
        let scopes = v["scopes"]
            .as_array()
            .ok_or_else(|| anyhow!("explicit semantic indexing scopes required"))?
            .iter()
            .map(|x| {
                x.as_str()
                    .filter(|x| !x.is_empty() && x.len() <= 160)
                    .map(str::to_owned)
                    .ok_or_else(|| anyhow!("invalid indexing scope"))
            })
            .collect::<Result<Vec<_>>>()?;
        ensure!(
            !scopes.is_empty() && scopes.len() <= 20,
            "invalid semantic indexing scopes"
        );
        Ok(Some(Self {
            model,
            scopes,
            command,
            args,
            process: Mutex::new(None),
        }))
    }
    // Validate an explicit scope before any query text enters the local model.
    pub fn restrict_query(&self, ctx: Option<&CallContext>, params: &Value) -> Result<Value> {
        ensure!(params.is_object(), "invalid hybrid query");
        let mut p = params.clone();
        if let Some(c) = ctx.filter(|c| c.role != Role::Router) {
            ensure!(
                p["scope"].is_null() || p["scope"] == c.scope,
                "scope not permitted"
            );
            p["scope"] = json!(c.scope);
        }
        if let Some(scope) = p["scope"].as_str() {
            ensure!(
                self.scopes.iter().any(|configured| configured == scope),
                "semantic indexing not authorized for requested scope"
            );
        } else {
            ensure!(p["scope"].is_null(), "invalid semantic scope");
        }
        if let Some(scopes) = p["scopes"].as_array() {
            ensure!(
                scopes.len() <= 20
                    && scopes.iter().all(|s| s
                        .as_str()
                        .is_some_and(|s| self.scopes.iter().any(|configured| configured == s))),
                "semantic indexing not authorized for requested scopes"
            );
        } else {
            ensure!(p["scopes"].is_null(), "invalid semantic scope list");
            p["scopes"] = json!(self.scopes);
        }
        Ok(p)
    }
    pub fn encode(&self, kind: &str, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        ensure!(
            matches!(kind, "query" | "passage") && (1..=BATCH).contains(&texts.len()),
            "invalid encoder batch"
        );
        let mut proc = if kind == "query" {
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            loop {
                match self.process.try_lock() {
                    Ok(guard) => break guard,
                    Err(std::sync::TryLockError::Poisoned(_)) => bail!("encoder unavailable"),
                    Err(std::sync::TryLockError::WouldBlock)
                        if std::time::Instant::now() < deadline =>
                    {
                        thread::sleep(Duration::from_millis(20))
                    }
                    Err(std::sync::TryLockError::WouldBlock) => {
                        bail!("local semantic encoder is busy; refine or use lexical search")
                    }
                }
            }
        } else {
            self.process
                .lock()
                .map_err(|_| anyhow!("encoder unavailable"))?
        };
        if proc.is_none() {
            *proc = Some(Process::start(&self.command, &self.args)?);
        }
        let response = proc.as_ref().expect("started encoder").request(kind, texts);
        if response.is_err() {
            // Never reuse an unknown stream position after a failed frame/timeout.
            proc.take();
        }
        response
    }
}

#[derive(Debug)]
pub struct Source {
    rowid: i64,
    reference: String,
    kind: String,
    scope: String,
    stamp: i64,
    body: String,
    provenance: String,
}

impl Source {
    pub fn passage(&self) -> String {
        // One bounded passage per source; lexical search still covers the entire original.
        self.body.chars().take(2048).collect()
    }
}

pub fn clean_model(c: &Connection, encoder: Option<&Encoder>) -> Result<()> {
    if let Some(encoder) = encoder {
        c.execute("DELETE FROM k_vectors WHERE model<>?1 OR scope NOT IN (SELECT value FROM json_each(?2))",
            params![encoder.model, json!(encoder.scopes).to_string()])?;
    } else {
        c.execute("DELETE FROM k_vectors", [])?;
    }
    Ok(())
}

impl Knowledge {
    // Snapshot a small batch, then release the Store before invoking the CPU model.
    pub fn semantic_batch(
        &self,
        c: &Connection,
        encoder: &Encoder,
        after: i64,
    ) -> Result<(i64, Vec<Source>, bool)> {
        let mut q = c.prepare("SELECT rowid,ref,kind,scope,CAST(stamp AS INTEGER),body FROM k_fts f
            WHERE rowid>?1 AND scope IN (SELECT value FROM json_each(?2))
              AND NOT EXISTS(SELECT 1 FROM k_vectors v WHERE model=?3 AND v.ref=f.ref AND v.scope=f.scope AND v.fts_row=f.rowid)
            ORDER BY rowid LIMIT ?4")?;
        let mut raw = q
            .query_map(
                params![
                    after,
                    json!(encoder.scopes).to_string(),
                    encoder.model,
                    BATCH as i64
                ],
                |r| {
                    Ok(Source {
                        rowid: r.get(0)?,
                        reference: r.get(1)?,
                        kind: r.get(2)?,
                        scope: r.get(3)?,
                        stamp: r.get(4)?,
                        body: r.get(5)?,
                        provenance: String::new(),
                    })
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        // Bound long-message batches by total encoded characters, not only row count.
        // Preserve the remaining rowids for the next scan; short chat histories still use full batches.
        let original_len = raw.len();
        let mut chars = 0;
        let take = raw
            .iter()
            .take_while(|source| {
                chars += source.body.chars().take(2048).count();
                chars <= 12_288
            })
            .count();
        raw.truncate(take.max(usize::from(original_len != 0)));
        let complete = original_len < BATCH && raw.len() == original_len;
        let next = if complete {
            c.query_row("SELECT coalesce(max(rowid),0) FROM k_fts", [], |r| {
                r.get::<_, i64>(0)
            })?
            .max(after)
        } else {
            raw.last().map_or(after, |s| s.rowid)
        };
        let mut sources = Vec::new();
        for mut src in raw {
            if let Some(current) = self.fetch(c, &src.reference, Some(&src.scope), false)? {
                src.provenance = current["source_event_id"]
                    .as_str()
                    .filter(|x| !x.is_empty())
                    .unwrap_or(&src.reference)
                    .to_owned();
                if current["evidence_refs"].is_null() && !src.body.trim().is_empty() {
                    sources.push(src);
                }
            }
        }
        Ok((next, sources, complete))
    }
    pub fn semantic_commit(
        &self,
        c: &mut Connection,
        encoder: &Encoder,
        batch: Vec<Source>,
        vectors: Vec<Vec<f32>>,
    ) -> Result<()> {
        ensure!(
            batch.len() == vectors.len(),
            "embedding batch count mismatch"
        );
        let tx = c.transaction()?;
        for (src, vector) in batch.into_iter().zip(vectors) {
            let still:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM k_fts WHERE rowid=?1 AND ref=?2 AND scope=?3 AND kind=?4 AND body=?5 AND CAST(stamp AS INTEGER)=?6)",
                params![src.rowid,src.reference,src.scope,src.kind,src.body,src.stamp],|r|r.get(0))?;
            if !still {
                continue;
            }
            let Some(current) = self.fetch(&tx, &src.reference, Some(&src.scope), false)? else {
                continue;
            };
            let provenance = current["source_event_id"]
                .as_str()
                .filter(|x| !x.is_empty())
                .unwrap_or(&src.reference);
            if provenance != src.provenance || !current["evidence_refs"].is_null() {
                continue;
            }
            // Compare actual source after the lock-free operation. Only the derivative is inserted.
            let bytes: Vec<u8> = vector.into_iter().flat_map(f32::to_le_bytes).collect();
            tx.execute("INSERT INTO k_vectors(model,ref,kind,scope,stamp,fts_row,provenance,vector) VALUES(?,?,?,?,?,?,?,?)
                ON CONFLICT(model,ref,scope) DO UPDATE SET kind=excluded.kind,stamp=excluded.stamp,fts_row=excluded.fts_row,provenance=excluded.provenance,vector=excluded.vector",
                params![encoder.model,src.reference,src.kind,src.scope,src.stamp,src.rowid,src.provenance,bytes])?;
        }
        tx.commit()?;
        Ok(())
    }
}

pub fn counts(c: &Connection, encoder: &Encoder) -> Result<(i64, i64)> {
    let scopes = json!(encoder.scopes).to_string();
    let indexed = c.query_row(
        "SELECT count(*) FROM k_vectors WHERE model=?",
        [&encoder.model],
        |r| r.get(0),
    )?;
    let total = c.query_row(
        "SELECT count(*) FROM k_fts WHERE scope IN (SELECT value FROM json_each(?))",
        [scopes],
        |r| r.get(0),
    )?;
    Ok((indexed, total))
}
