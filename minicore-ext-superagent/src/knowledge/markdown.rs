//! File paths, Markdown section addressing and same-directory atomic replacement.
use super::*;
use std::{fs, io::Write, ops::Range};
pub(super) struct Section {
    pub(super) key: String,
    head: usize,
    body: Range<usize>,
}
const MAX_FILE: u64 = 2 * 1024 * 1024;
/// Addressable ATX headings outside fenced code blocks. A parent owns its own prose, not its descendants.
pub(super) fn sections(text: &str) -> Result<Vec<Section>> {
    let mut v: Vec<Section> = Vec::new();
    let mut stack: Vec<(usize, &str)> = vec![];
    let mut offset = 0;
    let mut fence: Option<(u8, usize)> = None;
    for line in text.split_inclusive('\n') {
        let raw = line.trim_end_matches(['\n', '\r']);
        let ind = raw.len() - raw.trim_start_matches(' ').len();
        let l = raw.trim_start_matches(' ');
        if ind <= 3 {
            let marker = l.as_bytes().first().copied().unwrap_or(0);
            let run = l.bytes().take_while(|b| *b == marker).count();
            if matches!(marker, b'`' | b'~') && run >= 3 {
                if fence.is_some_and(|(x, n)| x == marker && run >= n && l[run..].trim().is_empty())
                {
                    fence = None;
                } else if fence.is_none() {
                    fence = Some((marker, run));
                }
            } else if fence.is_none()
                && marker == b'#'
                && run <= 6
                && l.as_bytes()
                    .get(run)
                    .is_some_and(|b| b.is_ascii_whitespace())
            {
                let title = l[run..].trim();
                if !title.is_empty() {
                    while stack.last().is_some_and(|(n, _)| *n >= run) {
                        stack.pop();
                    }
                    stack.push((run, title));
                    if let Some(last) = v.last_mut() {
                        last.body.end = offset;
                    }
                    v.push(Section {
                        key: stack
                            .iter()
                            .map(|(_, t)| *t)
                            .collect::<Vec<_>>()
                            .join(" / "),
                        head: offset,
                        body: offset + line.len()..text.len(),
                    });
                }
            }
        }
        offset += line.len();
    }
    Ok(v)
}
pub(super) fn safe_parts(doc: &str) -> Result<Option<&str>> {
    let p: Vec<_> = doc.split('/').collect();
    match &p[..] {
        ["MEMORY.md" | "LESSONS.md" | "WORKFLOWS.md"] => Ok(None),
        [
            "projects",
            project,
            "PROJECT.md" | "LESSONS.md" | "WORKFLOWS.md",
        ] if !project.is_empty()
            && project.len() <= 128
            && project
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_') =>
        {
            Ok(Some(project))
        }
        _ => bail!("invalid knowledge document"),
    }
}
pub(super) fn real_path(root: &Path, doc: &str) -> Result<PathBuf> {
    safe_parts(doc)?;
    let path = root.join(doc);
    checked_path(&path)?;
    Ok(path)
}
pub(super) fn checked_path(root: &Path) -> Result<()> {
    ensure!(
        !root
            .components()
            .any(|v| matches!(v, std::path::Component::ParentDir)),
        "invalid notes root"
    );
    for a in root.ancestors() {
        match fs::symlink_metadata(a) {
            Ok(m) => ensure!(!m.file_type().is_symlink(), "symlink is not a notes target"),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}
pub(super) fn read_file(path: &Path) -> Result<String> {
    match fs::metadata(path) {
        Ok(m) => {
            ensure!(
                m.is_file() && m.len() <= MAX_FILE,
                "not a supported Markdown document"
            );
            Ok(fs::read_to_string(path)?)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(String::new()),
        Err(e) => Err(e.into()),
    }
}
pub(super) fn atom(path: &Path, text: &str) -> Result<()> {
    ensure!(text.len() <= MAX_FILE as usize, "document size exceeded");
    let parent = path.parent().unwrap();
    fs::create_dir_all(parent)?;
    let mut f = tempfile::NamedTempFile::new_in(parent)?;
    f.write_all(text.as_bytes())?;
    f.as_file().sync_all()?;
    f.persist(path)?;
    #[cfg(unix)]
    fs::File::open(parent)?.sync_all()?;
    Ok(())
}
pub(super) fn unique<'a>(ss: &'a [Section], h: &str) -> Result<Option<&'a Section>> {
    let mut it = ss.iter().filter(|v| v.key == h);
    let s = it.next();
    ensure!(
        it.next().is_none(),
        "ambiguous heading: rename or qualify it first"
    );
    Ok(s)
}
pub(super) fn content<'a>(text: &'a str, p: Option<&Section>) -> Option<&'a str> {
    p.map(|s| text[s.body.clone()].trim_end_matches(['\n', '\r']))
}
pub(super) fn rewrite(text: &str, heading: &str, body: Option<&str>) -> Result<String> {
    let ss = sections(text)?;
    let part = unique(&ss, heading)?;
    if let Some(b) = body {
        ensure!(sections(b)?.is_empty(), "patch can change only one section");
    }
    if let Some(sec) = part {
        let mut out = text.to_owned();
        if let Some(b) = body {
            out.replace_range(sec.body.clone(), &format!("{b}\n\n"));
        } else {
            ensure!(
                !ss.iter()
                    .any(|s| s.key.starts_with(&format!("{heading} / "))),
                "remove child headings explicitly before removing this heading"
            );
            out.replace_range(sec.head..sec.body.end, "");
        }
        return Ok(out);
    }
    let Some(b) = body else {
        return Ok(text.into());
    };
    let parts: Vec<_> = heading.split(" / ").collect();
    ensure!(
        (1..=6).contains(&parts.len())
            && parts
                .iter()
                .all(|s| !s.is_empty() && s.trim() == *s && !s.contains(['\r', '\n', '#'])),
        "invalid section heading"
    );
    let pos = if let Some((parent, _)) = heading.rsplit_once(" / ") {
        let parent = unique(&ss, parent)?.ok_or_else(|| anyhow!("parent heading missing"))?;
        ss.iter()
            .find(|x| x.head > parent.head && !x.key.starts_with(&format!("{} / ", parent.key)))
            .map_or(text.len(), |v| v.head)
    } else {
        text.len()
    };
    let mut out = text.to_owned();
    out.insert_str(
        pos,
        &format!(
            "{}{} {}\n{b}\n\n",
            if pos > 0 && !text[..pos].ends_with("\n\n") {
                "\n\n"
            } else {
                ""
            },
            "#".repeat(parts.len()),
            parts.last().unwrap()
        ),
    );
    Ok(out)
}
