use super::clean;
use minicore_ext_agy::AgyUsageProfile;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

pub(crate) const HELP: &str = "Usage: minicore-ext-agy quota [OPTIONS] [-- [FILTER]]
  --agy-bin PATH          AGY executable (prefer an absolute path; default: agy)
  --default               Include the default account
  --profile LABEL=ROOT    Add an isolated account (repeatable)
  --app-data-dir NAME     Single directory name (default: antigravity-cli)
  --require-separator     Require a literal -- before panel input
  -h, --help              Show help
Panel launchers must end their configured arguments with --. FILTER matches profile names.";

pub(crate) struct Config {
    pub(super) bin: String,
    pub(super) profiles: Vec<(String, Arc<AgyUsageProfile>)>,
    pub(super) notice: Option<&'static str>,
}

pub(crate) fn parse(args: &[String]) -> Result<Option<Config>, &'static str> {
    let Some((command, args)) = args.split_first() else {
        return Err("Missing command");
    };
    match command.as_str() {
        "-h" | "--help" => return Ok(None),
        "quota" => (),
        _ => return Err("Unknown command"),
    }
    // Never interpret any part of the panel's user-supplied suffix as configuration.
    let mut parts = args.splitn(2, |s| s == "--");
    let mut options = parts.next().unwrap_or_default().iter().map(String::as_str);
    let suffix = parts.next();
    let mut bin = None;
    let mut app_data = None;
    let mut accounts = Vec::new();
    while let Some(flag) = options.next() {
        let mut value = || {
            options
                .next()
                .filter(|v| !v.is_empty() && !v.starts_with('-'))
                .ok_or("Missing option value")
        };
        match flag {
            "-h" | "--help" => return Ok(None),
            "--require-separator" if suffix.is_none() => return Err("Missing -- separator"),
            "--require-separator" => (),
            "--agy-bin" if bin.is_none() => {
                let name = value()?;
                if name.chars().any(char::is_control)
                    || name.trim().is_empty()
                    || (!Path::new(name).is_absolute()
                        && (name.contains(['/', '\\', ':']) || matches!(name, "." | "..")))
                {
                    return Err("AGY executable must be an absolute path or a bare name");
                }
                bin = Some(name);
            }
            "--app-data-dir" if app_data.is_none() => app_data = Some(value()?),
            "--default" => accounts.push(("default".to_owned(), None)),
            "--profile" => {
                let (name, root) = value()?.split_once('=').ok_or("Expected LABEL=ROOT")?;
                let name = clean(name);
                if name.is_empty() || name.eq_ignore_ascii_case("default") {
                    return Err("Invalid or reserved profile label");
                }
                accounts.push((name, Some(root)));
            }
            _ => return Err("Unknown or duplicate option; place profile filters after --"),
        }
    }
    if accounts.is_empty() {
        accounts.push(("default".into(), None));
    }
    let mut names = std::collections::HashSet::new();
    let mut profiles = Vec::new();
    for (label, root) in accounts {
        if !names.insert(label.to_lowercase()) {
            return Err("Duplicate profile label");
        }
        profiles.push((label, Arc::new(AgyUsageProfile::resolve(root, app_data)?)));
    }
    let notice = match suffix.unwrap_or_default() {
        [] => None,
        [filter] => {
            let filter = clean(filter).to_lowercase();
            let matches = |(label, _): &(String, _)| label.to_lowercase().contains(&filter);
            if profiles.iter().any(matches) {
                profiles.retain(matches);
                None
            } else {
                Some("No matching profile; showing all")
            }
        }
        _ => Some("Expected one filter after --; showing all"),
    };
    Ok(Some(Config {
        bin: bin.unwrap_or("agy").into(),
        profiles,
        notice,
    }))
}

pub(super) fn executable(name: &str, path: Option<&str>) -> Option<PathBuf> {
    let file = Path::new(name);
    #[cfg(windows)]
    let file = if file.extension().is_none() {
        file.with_extension("exe")
    } else {
        file.to_path_buf()
    };
    #[cfg(windows)]
    if !file.extension()?.to_str()?.eq_ignore_ascii_case("exe") {
        return None;
    }
    if file.is_absolute() {
        return Some(file.to_path_buf());
    }
    if file.file_name()? != file.as_os_str() {
        return None;
    }
    std::env::split_paths(path?)
        .filter(|dir| dir.is_absolute())
        .map(|dir| dir.join(file.as_os_str()))
        .find(|candidate| {
            let Ok(meta) = candidate.metadata() else {
                return false;
            };
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if meta.permissions().mode() & 0o111 == 0 {
                    return false;
                }
            }
            meta.is_file()
        })
}
