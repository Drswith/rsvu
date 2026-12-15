//! Exact redaction rule specifications mirrored from `déjà vu v0.25.5` (`internal/redact/redact.go`).

use regex::Captures;
use std::borrow::Cow;

use super::guards::{
    FLAG_SEEDS, INTL_ONLY_SEEDS, KEY_KW_SEEDS, KV_SEEDS, LOGIN_SEEDS, PROSE_SEEDS, PROVIDER_SEEDS,
    always_false, fmt_aws_secret, fmt_bearer, fmt_generic_kv, fmt_kv_6_intl, fmt_provider,
    fmt_webhook, guard_intl_value, guard_login_port, guard_not_secret, guard_password_flag,
    guard_prose_password, guard_quoted_assigned, guard_telegram, guard_user_pair,
};

/// Replacement mode for a compiled redaction rule.
#[derive(Clone, Copy, Debug)]
pub enum ReplaceMode {
    /// Replace the full match with a static marker.
    Whole(&'static str, &'static str),
    /// Replace capture group index `group` if `guard` does not skip it.
    Group {
        /// 1-based capture group index.
        group: usize,
        /// Static replacement marker.
        marker: &'static str,
        /// Rule kind label.
        kind: &'static str,
        /// Optional predicate returning `true` to skip replacing this match.
        guard: fn(&Captures<'_>) -> bool,
    },
    /// Custom submatch formatter returning `(replacement, kind)`.
    Custom(fn(&Captures<'_>) -> Option<(String, &'static str)>),
}

/// Static specification of one redaction rule in `v0.25.5` execution order.
#[derive(Clone, Debug)]
pub struct RuleSpec {
    /// Stable rule identifier.
    pub name: &'static str,
    /// Full regular expression pattern string.
    pub pattern: Cow<'static, str>,
    /// Literal prefilter seeds (`>= 3` bytes, matched case-insensitively by Aho-Corasick).
    pub literal_seeds: &'static [&'static str],
    /// How matches are spliced into the text.
    pub mode: ReplaceMode,
}

const KV_VALUE: &str = r"[A-Za-z0-9/+=._-]{16,}(?:[!#$%^*~@]+[A-Za-z0-9/+=._-]*)*";
const PEM_BREAK: &str = r"(?:[ \t]*\r?\n|(?:\\+r)?\\+n)[ \t]*";

fn whole(
    name: &'static str,
    pat: &'static str,
    seeds: &'static [&'static str],
    marker: &'static str,
    kind: &'static str,
) -> RuleSpec {
    RuleSpec {
        name,
        pattern: Cow::Borrowed(pat),
        literal_seeds: seeds,
        mode: ReplaceMode::Whole(marker, kind),
    }
}

fn grp(
    name: &'static str,
    pat: &'static str,
    seeds: &'static [&'static str],
    group: usize,
    marker: &'static str,
    kind: &'static str,
    guard: fn(&Captures<'_>) -> bool,
) -> RuleSpec {
    RuleSpec {
        name,
        pattern: Cow::Borrowed(pat),
        literal_seeds: seeds,
        mode: ReplaceMode::Group {
            group,
            marker,
            kind,
            guard,
        },
    }
}

fn cust_s(
    name: &'static str,
    pat: &'static str,
    seeds: &'static [&'static str],
    f: fn(&Captures<'_>) -> Option<(String, &'static str)>,
) -> RuleSpec {
    RuleSpec {
        name,
        pattern: Cow::Borrowed(pat),
        literal_seeds: seeds,
        mode: ReplaceMode::Custom(f),
    }
}

fn cust_o(
    name: &'static str,
    pat: String,
    seeds: &'static [&'static str],
    f: fn(&Captures<'_>) -> Option<(String, &'static str)>,
) -> RuleSpec {
    RuleSpec {
        name,
        pattern: Cow::Owned(pat),
        literal_seeds: seeds,
        mode: ReplaceMode::Custom(f),
    }
}

/// Returns the ordered rule list matching `déjà vu v0.25.5` (`redactKeyShapes` -> `redactAssignments` -> `redactCLIFlags`).
pub fn build_rule_specs() -> Vec<RuleSpec> {
    let pem_open = format!(
        r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY[A-Z0-9 ]*-----(?:{PEM_BREAK}[A-Za-z][A-Za-z-]*: [^\r\n\\]*)*(?:{PEM_BREAK})?(?:{PEM_BREAK}[A-Za-z0-9+/=]{{16,}}[ \t]*)+"
    );
    let generic_kv = format!(
        r"(?i)\b([\w.-]{{0,64}}?(?:api[_-]?key|secret|token|passwd|password|authorization))(\\*['\x22]?\s*[:=]\s*)(\\*['\x22]?)({KV_VALUE})(\\*['\x22]?)"
    );
    let env_key = format!(
        r"\b([A-Z][A-Z0-9]*(?:_[A-Z0-9]+)*_KEY)(\\*['\x22]?\s*[:=]\s*)(\\*['\x22]?)({KV_VALUE})(\\*['\x22]?)"
    );
    let generic_intl = format!(
        r"(?i)(^|[^\p{{L}}\p{{N}}_])(парол[ьяею]|токен[ауы]?|секрет[ауы]?|ключ[аеиуом]?|contraseña|senha|passwort|密码|密碼|パスワード|비밀번호)(\\*['\x22]?\s*[:=]\s*)(\\*['\x22]?)({KV_VALUE})(\\*['\x22]?)"
    );
    let generic_intl_filler = format!(
        r"(?i)(^|[^\p{{L}}\p{{N}}_])(парол[ьяею]|токен[ауы]?|секрет[ауы]?|ключ[аеиуом]?|contraseña|senha|passwort|密码|密碼|パスワード|비밀번호)([^\p{{L}}\n:=\[]{{0,32}}[:=]\s*)(\\*['\x22]?)({KV_VALUE})(\\*['\x22]?)"
    );

    vec![
        whole(
            "rsvu-canary",
            r"(?:(?:sk-|ghp_|AKIA_)?RSVU_CANARY_SECRET_[A-Z0-9_]+)",
            &["RSVU_CANARY_SECRET_"],
            "[redacted:canary-secret]",
            "canary-secret",
        ),
        whole(
            "pem-private",
            r"(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY[A-Z0-9 ]*-----.*?-----END [A-Z0-9 ]*PRIVATE KEY[A-Z0-9 ]*-----",
            &["-----BEGIN"],
            "[redacted:private-key]",
            "private-key",
        ),
        RuleSpec {
            name: "pem-private-open",
            pattern: Cow::Owned(pem_open),
            literal_seeds: &["-----BEGIN"],
            mode: ReplaceMode::Whole("[redacted:private-key]", "private-key"),
        },
        grp(
            "url-credentials",
            r"\b([A-Za-z][A-Za-z0-9+.-]*://)([^\s/@:]*):([^\s]+)@([^\s]+)",
            &["://"],
            3,
            "[redacted:url-credentials]",
            "url-credentials",
            always_false,
        ),
        cust_s(
            "webhook-url",
            r"(/(?:services|workflows|triggers)/[A-Za-z0-9]+/[A-Za-z0-9]+/|/api/webhooks/[0-9]+/)([A-Za-z0-9_-]{16,})",
            &["/services/", "/workflows/", "/triggers/", "/api/webhooks/"],
            fmt_webhook,
        ),
        cust_s(
            "aws-secret",
            r#"(?i)\b(aws[_-]?secret[_-]?access[_-]?key)(\\*['"]?\s*[:=]\s*)(\\*['"]?)([A-Za-z0-9/+=_-]{32,})(\\*['"]?)"#,
            &["aws"],
            fmt_aws_secret,
        ),
        whole(
            "aws-access-key",
            r"A(?:KIA|SIA)[0-9A-Z]{16}",
            &["AKIA", "ASIA"],
            "[redacted:aws-access-key]",
            "aws-access-key",
        ),
        cust_s(
            "provider",
            r"\b(gh[opsur]_[A-Za-z0-9_]{20,}|github_pat_[A-Za-z0-9_]{20,}|glpat-[A-Za-z0-9_-]{20,}|(?:sk|rk)_(?:live|test)_[A-Za-z0-9]{16,}|sk-[A-Za-z0-9_-]*[A-Za-z0-9]{20,}[A-Za-z0-9_-]*|gsk_[A-Za-z0-9]{20,}|xai-[A-Za-z0-9]{20,}|hf_[A-Za-z0-9]{20,}|npm_[A-Za-z0-9]{30,}|xox[bpcs]-[A-Za-z0-9-]{10,}|AIza[0-9A-Za-z_-]{30,})\b",
            PROVIDER_SEEDS,
            fmt_provider,
        ),
        grp(
            "telegram-bot-token",
            r"(?:^|[^0-9])([0-9]{5,16}:A[A-Za-z0-9_-]{34,})",
            &[],
            1,
            "[redacted:telegram-bot-token]",
            "telegram-bot-token",
            guard_telegram,
        ),
        grp(
            "quoted-secret",
            r#"(?i)\b(password|passwd|pwd|secret|token|api[\s_-]?key)(\s+(?:is\s+|was\s+|for\s+)?)(\\*["'`])([^"'`\n]{6,80})(\\*["'`])"#,
            KEY_KW_SEEDS,
            4,
            "[redacted:quoted-secret]",
            "quoted-secret",
            always_false,
        ),
        cust_s(
            "auth-token",
            r#"(?i)\b(authorization\\*["']?\s*[:=]\s*\\*["']?\s*token)(\s+)([A-Za-z0-9._~+/=-]{16,})"#,
            &["authorization"],
            fmt_bearer,
        ),
        cust_s(
            "bearer-basic",
            r"(?i)\b(Bearer|Basic)(\s+)([A-Za-z0-9._~+/=-]{16,})",
            &["bearer", "basic"],
            fmt_bearer,
        ),
        whole(
            "jwt",
            r"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{4,}\.[A-Za-z0-9_-]{4,}\b",
            &["eyJ"],
            "[redacted:jwt]",
            "jwt",
        ),
        cust_o("generic-kv", generic_kv, KV_SEEDS, fmt_generic_kv),
        cust_o("env-key", env_key, &["_KEY"], fmt_generic_kv),
        grp(
            "quoted-assigned-secret",
            r#"(?i)\b(password|passwd|pwd|secret|token|api[\s_-]?key)(\\*['"]?\s*[:=]\s*)(\\*["'`])([^"'`\n]{6,80})(\\*["'`])"#,
            KEY_KW_SEEDS,
            4,
            "[redacted:quoted-secret]",
            "quoted-secret",
            guard_quoted_assigned,
        ),
        cust_o(
            "generic-kv-intl",
            generic_intl,
            INTL_ONLY_SEEDS,
            fmt_kv_6_intl,
        ),
        cust_o(
            "generic-kv-intl-filler",
            generic_intl_filler,
            INTL_ONLY_SEEDS,
            fmt_kv_6_intl,
        ),
        grp(
            "password-flag",
            r#"(?i)(^|\s)(--?(?:password|passwd|pwd|passphrase|secret|token|api[_-]?key|auth[_-]?token|access[_-]?token|client[_-]?secret))([ =]\\*['"]?)([^\s'"]{3,128})"#,
            FLAG_SEEDS,
            4,
            "[redacted:credential]",
            "credential",
            guard_password_flag,
        ),
        grp(
            "password-assign",
            r#"(?i)\b([\w.-]{0,64}?(?:password|passwd|pwd))(\\*['"]?=\s*)(\\*['"]?)([^\s'"&]{3,128})"#,
            &["passw", "pwd"],
            4,
            "[redacted:credential]",
            "credential",
            guard_not_secret,
        ),
        grp(
            "pass-suffix-assign",
            r#"(?i)(?:^|[^\w.-])([\w.-]*[_.\-]pass)(\\*['"]?=\s*)(\\*['"]?)([^\s'"&]{3,128})"#,
            &["pass"],
            4,
            "[redacted:credential]",
            "credential",
            guard_not_secret,
        ),
        grp(
            "prose-password",
            r#"(?i)(?:^|[^\p{L}\p{N}_])(password|passphrase|парол[ьяею])(\s+(?:is|was|это|будет)\s+)(\\*['"]?)([^\s'"]{8,128})"#,
            PROSE_SEEDS,
            4,
            "[redacted:credential]",
            "credential",
            guard_prose_password,
        ),
        grp(
            "intl-value",
            r#"(?i)(?:^|[^\p{L}\p{N}_])(парол[ьяею]|токен[ауы]?|секрет[ауы]?|ключ[аеиуом]?|contraseña|senha|passwort|密码|密碼|パスワード|비밀번호|api[_-]?key|secret|token|passwd|password)([^\p{L}\n:=\[]?[^\n:=\[]{0,32}[:=]\s*)(\\*['"]?)([^\s'"]*[^\x00-\x7f][^\s'"]*)(\\*['"]?)"#,
            KV_SEEDS,
            4,
            "[redacted:credential]",
            "credential",
            guard_intl_value,
        ),
        grp(
            "sshpass",
            r#"(?i)\bsshpass\b[^\n]{0,64}?-p[ =]?['"]?([^\s'"]{3,})"#,
            &["sshpass"],
            1,
            "[redacted:command-password]",
            "command-password",
            always_false,
        ),
        grp(
            "user-pair",
            r#"(?i)(?:^|\s)(?:-u|--user)[ =]['"]?([^\s:'"]{1,64}):([^\s'"]{3,})"#,
            &[],
            2,
            "[redacted:command-password]",
            "command-password",
            guard_user_pair,
        ),
        grp(
            "mysql-pass",
            r#"(?i)\b(?:mysql|mysqladmin|mysqldump|mariadb)\b[^\n]{0,120}?\s-p([^\s'"-]\S{2,})"#,
            &["mysql", "mariadb"],
            1,
            "[redacted:command-password]",
            "command-password",
            always_false,
        ),
        grp(
            "login-pass",
            r#"(?i)\b(?:login|redis-cli|ftp|smbclient)\b[^\n]{0,120}?\s(?:-p|-a|--password|--with-token)[ =<]{1,6}['"]?([^\s'"]{3,})"#,
            LOGIN_SEEDS,
            1,
            "[redacted:command-password]",
            "command-password",
            guard_login_port,
        ),
        grp(
            "netrc",
            r"(?i)\b(?:machine|login)\s+\S+[^\n]{0,120}?\b(?:password|passwd)\s+([^\s'\x22]{3,})",
            &["passw"],
            1,
            "[redacted:password]",
            "password",
            always_false,
        ),
        grp(
            "cookie",
            r"(?i)\b(?:set-)?cookie:[ \t]*([^\n\[]{8,400})",
            &["cookie:"],
            1,
            "[redacted:cookie]",
            "cookie",
            always_false,
        ),
    ]
}
