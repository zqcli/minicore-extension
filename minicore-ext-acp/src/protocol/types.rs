//! ACP JSON-RPC 2.0 wire types, configuration options, and error mapping.

use minicore_host_protocol::{Fault, FaultKind};
use serde::Deserialize;
use serde_json::Value;
use std::{future::Future, pin::Pin, sync::Arc};

/// Handler invoked when the ACP server sends `session/request_permission`.
pub type PermissionHandler = Arc<
    dyn Fn(
            Value,
            tokio_util::sync::CancellationToken,
        ) -> Pin<Box<dyn Future<Output = crate::permissions::PermissionReply> + Send>>
        + Send
        + Sync
        + 'static,
>;

/// Usage counters returned on an ACP `session/prompt` response.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AcpUsage {
    #[serde(default)]
    pub input_tokens: Option<u64>,
    #[serde(default)]
    pub output_tokens: Option<u64>,
    #[serde(default)]
    pub thought_tokens: Option<u64>,
    #[serde(default)]
    pub cached_read_tokens: Option<u64>,
    #[serde(default)]
    pub cached_write_tokens: Option<u64>,
    #[serde(default)]
    pub total_tokens: Option<u64>,
}

/// Structured result of an ACP `session/prompt` request.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AcpPromptResult {
    #[serde(default)]
    pub stop_reason: Option<String>,
    #[serde(default)]
    pub usage: Option<AcpUsage>,
}

/// Selectable session configuration option (`model`, `thought_level`, etc.).
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AcpConfigOption {
    pub id: String,
    #[serde(default)]
    pub category: Option<String>,
    #[serde(default)]
    pub current_value: Option<String>,
    #[serde(default)]
    pub options: Vec<AcpConfigChoiceEntry>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(untagged)]
pub enum AcpConfigChoiceEntry {
    Choice {
        value: String,
    },
    Group {
        #[serde(default)]
        options: Vec<AcpConfigChoice>,
    },
}

#[derive(Clone, Debug, Deserialize)]
pub struct AcpConfigChoice {
    pub value: String,
}

impl AcpConfigOption {
    pub fn values(&self) -> Vec<String> {
        let mut out = Vec::new();
        for entry in &self.options {
            match entry {
                AcpConfigChoiceEntry::Choice { value, .. } => out.push(value.clone()),
                AcpConfigChoiceEntry::Group { options } => {
                    for opt in options {
                        out.push(opt.value.clone());
                    }
                }
            }
        }
        out
    }
}

/// Parsed response of `session/new` or `session/resume`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AcpSessionOpened {
    #[serde(default)]
    pub session_id: String,
    #[serde(default)]
    pub config_options: Vec<AcpConfigOption>,
}

/// Parsed `initialize` result (tolerant of extension fields).
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AcpInitializeResult {
    #[serde(default)]
    pub agent_capabilities: Value,
}

impl AcpInitializeResult {
    pub fn supports_http_mcp(&self) -> bool {
        self.agent_capabilities
            .pointer("/mcpCapabilities/http")
            .or_else(|| self.agent_capabilities.pointer("/mcp_capabilities/http"))
            .and_then(Value::as_bool)
            .unwrap_or(false)
    }
}

#[derive(Debug)]
pub(super) struct RpcErrorPayload {
    pub(super) code: i64,
    pub(super) message: String,
    pub(super) session_id: Option<String>,
}

/// Only explicit peer text is eligible for display. Never include the data object.
pub(crate) fn upstream_fault(message: &str) -> Fault {
    let mut text = String::with_capacity(message.len());
    let lower = message.to_ascii_lowercase();
    let (mut copied, mut cursor) = (0, 0);
    // Match complete fields, not words elsewhere in the error. ASCII folding
    // keeps byte offsets valid in the original UTF-8 text, including CRLF.
    let word = |c: char| c.is_ascii_alphanumeric() || matches!(c, '_' | '-');
    while let Some(offset) = lower[cursor..].find(word) {
        let start = cursor + offset;
        let key = lower[start..].split(|c| !word(c)).next().unwrap();
        cursor = start + key.len();
        let rest = &lower[cursor..];
        let secret_start = if matches!(key, "http" | "https") && rest.starts_with("://") {
            let url = lower[start..]
                .split(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | '<' | '>'))
                .next()
                .unwrap()
                .trim_end_matches(['.', ',', ';', ')', ']']);
            if !is_auth_link(url) && !lower[..start].ends_with("authenticate the acp server: ") {
                continue;
            }
            cursor = start + url.len();
            start
        } else if key == "-----begin"
            && let Some(header) = rest
                .lines()
                .next()
                .filter(|s| s.ends_with(" private key-----"))
        {
            let end = format!("-----end{header}");
            cursor += rest.find(&end).map_or(rest.len(), |i| i + end.len());
            start
        } else {
            let Some(value) = credential_value(key, rest) else {
                continue;
            };
            let secret_start = cursor + value.start;
            cursor += value.end;
            secret_start
        };
        text.push_str(&message[copied..secret_start]);
        text.push_str("[redacted]");
        copied = cursor;
    }
    text.push_str(&message[copied..]);
    Fault::new(FaultKind::TurnModelUpstreamUnclassified, text)
}

fn credential_field(key: &str) -> bool {
    matches!(
        key,
        "access_token"
            | "refresh_token"
            | "id_token"
            | "api_key"
            | "api-key"
            | "apikey"
            | "password"
            | "client_secret"
    ) || key.ends_with("_api_key")
}

fn is_auth_link(url: &str) -> bool {
    let (path, query) = url.split_once(['?', '#']).unwrap_or((url, ""));
    let endpoint = path.rsplit('/').next().unwrap_or_default();
    if path.ends_with("/o/oauth2/auth") || path.ends_with("/oauth2/authorize") {
        return true;
    }
    query
        .split(['&', '#'])
        .any(|pair| match pair.split_once('=') {
            Some(("code" | "state" | "client_id" | "redirect_uri", _)) => {
                path.contains("/oauth")
                    || matches!(
                        endpoint,
                        "auth" | "callback" | "login" | "signin" | "authorize"
                    )
            }
            Some((key, _)) => key == "token" || credential_field(key),
            None => false,
        })
}

fn credential_value(key: &str, rest: &str) -> Option<std::ops::Range<usize>> {
    let field = rest.trim_start_matches(['"', '\'', ' ', '\t']);
    let value = field
        .strip_prefix(['=', ':'])?
        .trim_start_matches([' ', '\t']);
    let value = match key {
        "value" | "authorization" | "proxy-authorization" => {
            let quote = value.chars().next().filter(|&c| matches!(c, '"' | '\''));
            if key == "value" && quote.is_none() {
                return None;
            }
            let header = if quote.is_some() { &value[1..] } else { value };
            let token = header
                .strip_prefix("basic ")
                .or_else(|| header.strip_prefix("bearer "))?
                .trim_start_matches([' ', '\t']);
            if let Some(quote) = quote {
                let (secret, _) = token.split_once(quote)?;
                let start = rest.len() - token.len();
                return (!secret.is_empty() && !secret.contains(char::is_whitespace))
                    .then_some(start..start + secret.len());
            }
            token
        }
        "cookie" | "set-cookie" => {
            let start = rest.len() - value.len();
            return Some(start..start + value.find(['\r', '\n']).unwrap_or(value.len()));
        }
        // A bare `token:` is common in parser errors. Require an assignment or JSON key.
        "token" if field.starts_with('=') || rest.starts_with(['"', '\'']) => value,
        _ if credential_field(key) => value,
        _ => return None,
    };
    let start = rest.len() - value.len();
    if let Some(quote @ ('"' | '\'')) = value.chars().next() {
        let end = value[1..]
            .find([quote, '\r', '\n'])
            .unwrap_or(value.len() - 1);
        return Some(start + 1..start + 1 + end);
    }
    let secret = value
        .split(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | ',' | ';' | '}' | ')'))
        .next()?
        .trim_end_matches('.');
    (!secret.is_empty()).then_some(start..start + secret.len())
}

pub(super) fn map_rpc_error(
    method: &str,
    err: &RpcErrorPayload,
    auth_message: &str,
    resume_id: Option<&str>,
) -> Fault {
    let lower = err.message.to_ascii_lowercase();
    let kind = if method == "session/resume"
        && err.code == -32002
        && resume_id.is_some_and(|id| !id.is_empty() && Some(id) == err.session_id.as_deref())
    {
        // ACP -32002 also covers files. Require evidence for this exact session.
        FaultKind::TurnExternalSessionNotFound
    } else if err.code == -32000
        || lower.contains("authentication required")
        || lower.contains("no browser is available")
    {
        FaultKind::TurnModelUpstreamAuthenticationFailed
    } else if err.code == -32602 {
        FaultKind::SessionConfigInvalid
    } else if lower.contains("rate limit") || lower.contains("429") || lower.contains("quota") {
        FaultKind::TurnModelUpstreamRateLimited
    } else {
        FaultKind::TurnModelRequestFailed
    };
    let msg = if kind == FaultKind::TurnModelUpstreamAuthenticationFailed {
        format!("{auth_message} during `{method}`")
    } else {
        format!("ACP `{method}` failed (code {}): {}", err.code, err.message)
    };
    Fault::new(kind, msg)
}

#[test]
fn authentication_diagnostics_are_preserved_verbatim() {
    let message = concat!(
        "  token: expired\r\nBearer token is invalid\nUnexpected token: 42\ntoken: invalid_request\n",
        "See https://example.invalid/docs/auth or https://example.invalid/docs/login?lang=en\n",
    );
    let fault = upstream_fault(message);
    assert_eq!(fault.code(), 4299);
    assert_eq!(fault.message(), message);
}

#[test]
fn mcp_authorization_redacts_only_the_credential() {
    for scheme in ["Bearer", "Basic"] {
        for header in [
            r#"{"name":"Authorization", "value":"SCHEME $TOKEN"}"#,
            r#"{"value":"SCHEME $TOKEN","name":"Authorization"}"#,
            r#"{"url":"http://example.invalid","value":"SCHEME $TOKEN"}"#,
            r#"{"Authorization":"SCHEME $TOKEN"}"#,
        ] {
            let message =
                format!("错误\r\n{header}\nBearer token is invalid").replace("SCHEME", scheme);
            assert_eq!(
                upstream_fault(&message).message(),
                message.replace("$TOKEN", "[redacted]")
            );
        }
    }
    for ordinary in [
        r#"{"name":"Authorization","value":"Bearer token is invalid"}"#,
        r#"{"Authorization":"Basic authentication failed"}"#,
        r#"{"value":"Bearer "}"#,
    ] {
        assert_eq!(upstream_fault(ordinary).message(), ordinary);
    }
}

#[test]
fn only_the_login_link_and_credential_values_are_redacted() {
    let fault = upstream_fault(concat!(
        "  登录失败\r\nSign in at https://example.invalid/oauth?code=$CODE, then retry.\n",
        "Authorization: Bearer $TOKEN; token: expired\r\n",
        "Authorization: Basic $CREDENTIAL\nCookie: a=$FIRST; b=$SECOND\r\n",
        "Retry https://example.invalid/path?refresh_token=$TOKEN after login\n",
        "-----BEGIN PRIVATE KEY-----\n$KEY\n-----END PRIVATE KEY-----\r\n",
        "{\"refresh_token\": \"$TOKEN\"} GOOGLE_API_KEY=$KEY\n",
        "See https://example.invalid/docs/auth\n",
    ));
    assert_eq!(fault.code(), 4299);
    assert_eq!(
        fault.message(),
        concat!(
            "  登录失败\r\nSign in at [redacted], then retry.\n",
            "Authorization: Bearer [redacted]; token: expired\r\n",
            "Authorization: Basic [redacted]\nCookie: [redacted]\r\n",
            "Retry [redacted] after login\n",
            "[redacted]\r\n",
            "{\"refresh_token\": \"[redacted]\"} GOOGLE_API_KEY=[redacted]\n",
            "See https://example.invalid/docs/auth\n",
        )
    );
}
