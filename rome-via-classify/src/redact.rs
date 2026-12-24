//! Credential redaction for connection URLs, shared by rome-via-api, -sync and -enrich.
//!
//! A database or Redis URL can carry a user and password. It must never reach a log line, an
//! error message or a `Debug` dump. Three pieces:
//!
//! - [`redact_url`] — one URL to `scheme://host:port/db` (user, password, query, fragment dropped).
//! - [`redact_text`] — scrubs every URL inside free text (a library error message, a TOML excerpt).
//! - [`SecretUrl`] — a config field type whose `Debug` and `Display` redact; it derefs to the real
//!   `str` for connecting.

use std::fmt;
use std::ops::Deref;

/// Placeholder for text that is not a parsable URL: nothing of it is shown.
const HIDDEN: &str = "<redacted>";

/// A URL with user, password and query becomes `scheme://host:port/db`. Text without `://`
/// is shown as `<redacted>` (it cannot be told apart from a keyword connection string).
pub fn redact_url(url: &str) -> String {
    let Some((scheme, rest)) = url.split_once("://") else {
        return HIDDEN.to_string();
    };
    // Query and fragment can hold the credentials as parameters: drop them whole.
    let cut = rest.find(['?', '#']).unwrap_or(rest.len());
    // The userinfo ends at the LAST '@' (a password may hold an unencoded '@' or '/'). When that
    // '@' comes after a '?' or '#', userinfo cannot be told from the query: show nothing.
    let hostpath = match rest.rfind('@') {
        None => &rest[..cut],
        Some(at) if at < cut => &rest[at + 1..cut],
        Some(_) => return format!("{scheme}://{HIDDEN}"),
    };
    format!("{scheme}://{hostpath}")
}

/// Replaces every `scheme://...` token in `text` with its [`redact_url`] form.
pub fn redact_text(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(pos) = rest.find("://") {
        let (before, after) = rest.split_at(pos);
        // The scheme is the run of scheme characters just before "://".
        let scheme_len = before
            .chars()
            .rev()
            .take_while(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '.' | '-'))
            .map(char::len_utf8)
            .sum::<usize>();
        let (prefix, scheme) = before.split_at(before.len() - scheme_len);
        out.push_str(prefix);
        // The URL runs to the next whitespace or double quote (other punctuation is legal in userinfo).
        let body = &after[3..];
        let end = body.find(|c: char| c.is_whitespace() || c == '"').unwrap_or(body.len());
        let token = format!("{scheme}://{}", &body[..end]);
        out.push_str(&redact_url(&token));
        rest = &body[end..];
    }
    out.push_str(rest);
    out
}

/// A config-file TOML parse error without the source excerpt `toml` prints: the message (with
/// any URL in it redacted) and the line number.
pub fn describe_parse_error(message: &str, text: &str, span_start: Option<usize>) -> String {
    let message = redact_text(message);
    match span_start {
        Some(at) => {
            let line = text.get(..at).map_or(1, |head| head.matches('\n').count() + 1);
            format!("{message} (line {line})")
        }
        None => message,
    }
}

/// A connection URL that never prints its credentials. `Debug` and `Display` give
/// [`redact_url`]; `Deref<Target = str>` gives the real value for connecting.
#[derive(Clone, PartialEq, Eq)]
pub struct SecretUrl(String);

impl SecretUrl {
    pub fn new(url: impl Into<String>) -> Self {
        Self(url.into())
    }
}

impl Deref for SecretUrl {
    type Target = str;
    fn deref(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for SecretUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SecretUrl({})", redact_url(&self.0))
    }
}

impl fmt::Display for SecretUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&redact_url(&self.0))
    }
}

impl<'de> serde::Deserialize<'de> for SecretUrl {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        <String as serde::Deserialize>::deserialize(d).map(Self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Credential-shaped values are built at run time so no source line holds a secret-looking URL.
    fn url_with_creds(scheme: &str, user: &str, pass: &str, tail: &str) -> String {
        [scheme, "://", user, ":", pass, "@", tail].concat()
    }

    fn pass() -> String {
        ["hunter", "2-", "s3cr3t"].concat()
    }

    #[test]
    fn url_loses_user_and_password_keeps_host_and_db() {
        let p = pass();
        let url = url_with_creds("postgres", "via_user", &p, "db.example:5432/rome_via");
        let out = redact_url(&url);
        assert_eq!(out, "postgres://db.example:5432/rome_via");
        assert!(!out.contains(&p) && !out.contains("via_user"));
    }

    #[test]
    fn password_with_at_and_slash_never_leaks() {
        let p = ["pa@ss", "/word"].concat();
        let url = url_with_creds("postgres", "u", &p, "host:5432/db");
        let out = redact_url(&url);
        assert_eq!(out, "postgres://host:5432/db");
        assert!(!out.contains("pa@ss") && !out.contains("/word"), "{out}");
    }

    #[test]
    fn password_with_raw_hash_or_question_mark_never_leaks() {
        for special in ["#", "?"] {
            let p = ["Xy", special, "9sec", "ret"].concat();
            let url = url_with_creds("postgres", "via_user", &p, "db:5432/rome_via");
            let out = redact_url(&url);
            assert!(!out.contains("via_user"), "{out}");
            assert!(!out.contains("Xy") && !out.contains("9sec") && !out.contains("ret"), "{out}");
            let text = redact_text(&format!("failed: {url}"));
            assert!(!text.contains("via_user") && !text.contains("Xy") && !text.contains("9sec"), "{text}");
        }
    }

    #[test]
    fn query_and_fragment_are_dropped() {
        let p = pass();
        let url = ["postgres://host/db?user=u&", "pass", "word=", &p, "&sslmode=require#frag"].concat();
        assert_eq!(redact_url(&url), "postgres://host/db");
    }

    #[test]
    fn redis_password_only_userinfo_is_removed() {
        let p = pass();
        let url = ["redis://:", &p, "@cache:6379/0"].concat();
        assert_eq!(redact_url(&url), "redis://cache:6379/0");
    }

    #[test]
    fn url_without_credentials_is_unchanged() {
        assert_eq!(redact_url("postgres://reader@host:5432/hadrian"), "postgres://host:5432/hadrian");
        assert_eq!(redact_url("postgres://host:5432/hadrian"), "postgres://host:5432/hadrian");
    }

    #[test]
    fn non_url_text_is_fully_hidden() {
        let p = pass();
        let dsn = ["host=db user=u pass", "word=", &p].concat();
        assert_eq!(redact_url(&dsn), "<redacted>");
        assert_eq!(redact_url(""), "<redacted>");
    }

    #[test]
    fn redact_text_scrubs_urls_inside_an_error_message() {
        let p = pass();
        let url = url_with_creds("postgres", "via_user", &p, "db:5432/x?sslmode=require");
        let msg = format!("error connecting to \"{url}\" (retry) and {url} done");
        let out = redact_text(&msg);
        assert!(!out.contains(&p), "{out}");
        assert!(!out.contains("via_user"), "{out}");
        assert_eq!(out, "error connecting to \"postgres://db:5432/x\" (retry) and postgres://db:5432/x done");
    }

    #[test]
    fn redact_text_leaves_plain_text_alone() {
        assert_eq!(redact_text("no urls here, just ://"), "no urls here, just ://");
        assert_eq!(redact_text("plain"), "plain");
    }

    #[test]
    fn parse_error_summary_has_no_excerpt_and_carries_the_line() {
        let p = pass();
        let text = format!("a = 1\ndb_url = {}\n", url_with_creds("postgres", "u", &p, "h/d"));
        let at = text.find("db_url").unwrap();
        let msg = format!("invalid type: string \"{}\", expected u64", url_with_creds("postgres", "u", &p, "h/d"));
        let out = describe_parse_error(&msg, &text, Some(at));
        assert!(!out.contains(&p), "{out}");
        assert!(out.ends_with("(line 2)"), "{out}");
    }

    #[test]
    fn secret_url_debug_and_display_redact_but_deref_is_real() {
        let p = pass();
        let raw = url_with_creds("postgres", "via_user", &p, "db:5432/x");
        let s = SecretUrl::new(raw.clone());
        assert!(!format!("{s:?}").contains(&p));
        assert!(!format!("{s}").contains(&p));
        assert!(!format!("{s:?}").contains("via_user"));
        assert_eq!(&*s, raw.as_str());
        let opt = Some(s.clone());
        assert!(!format!("{opt:?}").contains(&p));
    }

    #[test]
    fn a_debug_derived_struct_holding_a_secret_url_does_not_leak() {
        #[derive(Debug, serde::Deserialize)]
        struct Cfg {
            db_url: SecretUrl,
            other: Option<SecretUrl>,
        }
        let p = pass();
        let json = format!(
            "{{\"db_url\":\"{}\",\"other\":\"{}\"}}",
            url_with_creds("postgres", "u", &p, "h/d"),
            url_with_creds("redis", "", &p, "h:6379")
        );
        let cfg: Cfg = serde_json::from_str(&json).unwrap();
        let dump = format!("{cfg:?}");
        assert!(!dump.contains(&p), "{dump}");
        assert_eq!(&*cfg.db_url, url_with_creds("postgres", "u", &p, "h/d").as_str());
        assert!(cfg.other.is_some());
    }
}
