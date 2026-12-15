//! Guard predicates and custom match formatters for `v0.25.5` regex rules.

use regex::Captures;

pub(super) const PROVIDER_SEEDS: &[&str] = &[
    "ghp_",
    "gho_",
    "ghs_",
    "ghu_",
    "ghr_",
    "github_pat_",
    "glpat-",
    "sk_",
    "rk_",
    "sk-",
    "gsk_",
    "xai-",
    "hf_",
    "npm_",
    "xox",
    "AIza",
];
pub(super) const FLAG_SEEDS: &[&str] = &[
    "-passw",
    "-pwd",
    "-passphrase",
    "-secret",
    "-token",
    "-api",
    "-auth",
    "-access",
    "-client",
];
pub(super) const PROSE_SEEDS: &[&str] = &["password", "passphrase", "парол"];
pub(super) const LOGIN_SEEDS: &[&str] = &["login", "redis-cli", "ftp", "smbclient"];
pub(super) const KEY_KW_SEEDS: &[&str] = &[
    "password", "passwd", "pwd", "secret", "token", "api key", "api-key", "api_key", "apikey",
];
pub(super) const KV_SEEDS: &[&str] = &[
    "key",
    "secret",
    "token",
    "passw",
    "authorization",
    "парол",
    "токен",
    "секрет",
    "ключ",
    "contraseña",
    "senha",
    "passwort",
    "密码",
    "密碼",
    "パスワード",
    "비밀번호",
];
pub(super) const INTL_ONLY_SEEDS: &[&str] = &[
    "парол",
    "токен",
    "секрет",
    "ключ",
    "contraseña",
    "senha",
    "passwort",
    "密码",
    "密碼",
    "パスワード",
    "비밀번호",
];

pub(super) fn always_false(_: &Captures<'_>) -> bool {
    false
}

pub(super) fn guard_telegram(caps: &Captures<'_>) -> bool {
    caps.get(1)
        .and_then(|m| m.as_str().split_once(':'))
        .is_none_or(|(_, tail)| tail.len() != 35)
}

pub(super) fn guard_quoted_assigned(caps: &Captures<'_>) -> bool {
    caps.get(4)
        .is_some_and(|m| m.as_str().starts_with("[redacted:"))
}

pub(super) fn guard_not_secret(caps: &Captures<'_>) -> bool {
    caps.get(4).is_some_and(|m| not_a_secret_value(m.as_str()))
}

pub(super) fn guard_password_flag(caps: &Captures<'_>) -> bool {
    let v = caps.get(4).map_or("", |m| m.as_str());
    let sep = caps.get(3).map_or("", |m| m.as_str());
    not_a_secret_value(v) || prose_word_after_flag(sep, v)
}

pub(super) fn guard_prose_password(caps: &Captures<'_>) -> bool {
    let v = caps.get(4).map_or("", |m| m.as_str());
    not_a_secret_value(v) || !chosen_secret(v)
}

pub(super) fn guard_intl_value(caps: &Captures<'_>) -> bool {
    let v = caps.get(4).map_or("", |m| m.as_str());
    !worth_redacting_intl(v)
}

pub(super) fn guard_user_pair(caps: &Captures<'_>) -> bool {
    let u = caps.get(1).map_or("", |m| m.as_str());
    let p = caps.get(2).map_or("", |m| m.as_str());
    all_digits(u) && all_digits(p)
}

pub(super) fn guard_login_port(caps: &Captures<'_>) -> bool {
    let v = caps.get(1).map_or("", |m| m.as_str());
    let trimmed = v.trim_start_matches(|c: char| c.is_ascii_digit() || c == ':');
    trimmed.is_empty() && !v.is_empty()
}

pub(super) fn fmt_webhook(caps: &Captures<'_>) -> Option<(String, &'static str)> {
    let prefix = caps.get(1)?.as_str();
    Some((format!("{prefix}[redacted:webhook-url]"), "webhook-url"))
}

fn fmt_kv_5(
    caps: &Captures<'_>,
    marker: &str,
    kind: &'static str,
) -> Option<(String, &'static str)> {
    let c1 = caps.get(1)?.as_str();
    let c2 = caps.get(2)?.as_str();
    let c3 = caps.get(3)?.as_str();
    let c5 = caps.get(5)?.as_str();
    let close = if c3.is_empty() { "" } else { c5 };
    Some((format!("{c1}{c2}{c3}{marker}{close}"), kind))
}

pub(super) fn fmt_aws_secret(caps: &Captures<'_>) -> Option<(String, &'static str)> {
    fmt_kv_5(caps, "[redacted:aws-secret]", "aws-secret")
}

pub(super) fn fmt_generic_kv(caps: &Captures<'_>) -> Option<(String, &'static str)> {
    fmt_kv_5(caps, "[redacted:credential]", "credential")
}

pub(super) fn fmt_kv_6_intl(caps: &Captures<'_>) -> Option<(String, &'static str)> {
    let c1 = caps.get(1)?.as_str();
    let c2 = caps.get(2)?.as_str();
    let c3 = caps.get(3)?.as_str();
    let c4 = caps.get(4)?.as_str();
    let c6 = caps.get(6)?.as_str();
    let close = if c4.is_empty() { "" } else { c6 };
    Some((
        format!("{c1}{c2}{c3}{c4}[redacted:credential]{close}"),
        "credential",
    ))
}

pub(super) fn fmt_bearer(caps: &Captures<'_>) -> Option<(String, &'static str)> {
    let c1 = caps.get(1)?.as_str();
    let c2 = caps.get(2)?.as_str();
    Some((format!("{c1}{c2}[redacted:bearer-token]"), "bearer-token"))
}

pub(super) fn fmt_provider(caps: &Captures<'_>) -> Option<(String, &'static str)> {
    let v = caps.get(0)?.as_str();
    let kind = provider_kind(v);
    Some((format!("[redacted:{kind}]"), kind))
}

fn provider_kind(v: &str) -> &'static str {
    if v.starts_with("ghp_")
        || v.starts_with("gho_")
        || v.starts_with("ghs_")
        || v.starts_with("ghu_")
        || v.starts_with("ghr_")
        || v.starts_with("github_pat_")
    {
        return "github-token";
    }
    if v.starts_with("sk_live_")
        || v.starts_with("sk_test_")
        || v.starts_with("rk_live_")
        || v.starts_with("rk_test_")
    {
        return "stripe-key";
    }
    if v.starts_with("sk-ant-") {
        return "anthropic-key";
    }
    if v.starts_with("sk-") {
        return "openai-key";
    }
    if v.starts_with("gsk_") {
        return "groq-key";
    }
    if v.starts_with("xai-") {
        return "xai-key";
    }
    if v.starts_with("hf_") {
        return "huggingface-token";
    }
    if v.starts_with("glpat-") {
        return "gitlab-token";
    }
    if v.starts_with("npm_") {
        return "npm-token";
    }
    if v.starts_with("xoxb-")
        || v.starts_with("xoxp-")
        || v.starts_with("xoxc-")
        || v.starts_with("xoxs-")
    {
        return "slack-token";
    }
    if v.starts_with("AIza") {
        return "google-api-key";
    }
    "provider-token"
}

fn all_digits(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}

fn not_a_secret_value(v: &str) -> bool {
    let t = v.trim_matches(['"', '\'']);
    if t.is_empty() {
        return true;
    }
    if matches!(t.as_bytes()[0], b'$' | b'<' | b'%' | b'{' | b'*') {
        return true;
    }
    if matches!(
        t.to_ascii_lowercase().as_str(),
        "true"
            | "false"
            | "null"
            | "none"
            | "nil"
            | "empty"
            | "unset"
            | "changeme"
            | "password"
            | "redacted"
    ) {
        return true;
    }
    t.starts_with("[redacted")
}

fn prose_word_after_flag(sep: &str, v: &str) -> bool {
    if !sep.contains(' ') {
        return false;
    }
    let t = v.trim_matches(['"', '\'']);
    !t.is_empty() && t.len() <= 12 && t.bytes().all(|b| b.is_ascii_lowercase() || b == b'-')
}

fn chosen_secret(v: &str) -> bool {
    let t = v.trim_matches(['"', '\'']);
    let n = t.chars().count();
    if !(8..=128).contains(&n) {
        return false;
    }
    t.chars().any(|c| {
        c.is_ascii_digit()
            || matches!(
                c,
                '!' | '@'
                    | '#'
                    | '$'
                    | '%'
                    | '^'
                    | '&'
                    | '*'
                    | '_'
                    | '-'
                    | '+'
                    | '='
                    | '.'
                    | '/'
                    | '\\'
                    | '|'
                    | '~'
                    | ':'
            )
    })
}

fn worth_redacting_intl(v: &str) -> bool {
    let t = v.trim_matches(['"', '\'']);
    let n = t.chars().count();
    (8..=128).contains(&n) && !not_a_secret_value(t) && t.chars().any(|c| c.is_ascii_digit())
}
