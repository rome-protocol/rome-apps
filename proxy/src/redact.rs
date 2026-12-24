//! Keeps upstream RPC URLs and keys out of the errors the proxy returns
//! (`redact_upstream_errors`, default off).
//!
//! One structural guard: an RPC middleware layer checks every error response
//! before it leaves the proxy, so no handler or error mapping can bypass it.
//! Batch requests go through the same layer, one call at a time. An error whose
//! message or data holds `://`, a configured upstream host or a configured
//! upstream secret is replaced whole by [`REPLACEMENT_MESSAGE`] (code kept, data
//! removed); every other error passes through untouched. The original text goes
//! only to the proxy log, through [`Redactor::redact`].
//!
//! Subscription rejections and close notices are the exception: the server
//! writes them to the socket before the middleware sees them (the only one,
//! `eth_subscribe`'s, holds fixed text plus the caller's own `kind`).
//! With the setting off the layer holds no [`Redactor`] and returns every
//! response untouched.

use {
    jsonrpsee::{
        server::middleware::rpc::RpcServiceT,
        types::{ErrorObjectOwned, Id, Request},
        MethodResponse,
    },
    serde_json::Value,
    std::{future::Future, pin::Pin, sync::Arc},
};

/// The message of an error that held an upstream URL, host or secret.
pub const REPLACEMENT_MESSAGE: &str = "upstream request failed; details are in the proxy log";
/// Longest part of the original message the log line keeps.
const LOG_MESSAGE_MAX: usize = 2_048;
/// Replaces a URL, a configured upstream value or a host in the log text.
const UPSTREAM_PLACEHOLDER: &str = "<upstream>";
/// Replaces the value of a credential query parameter.
const CREDENTIAL_PLACEHOLDER: &str = "<redacted>";
/// Query-string credential names, matched in any case. Each must be followed by `=`.
const CREDENTIAL_KEYS: [&str; 8] = [
    "access_token",
    "api-key",
    "api_key",
    "apikey",
    "token",
    "secret",
    "auth",
    "key",
];
const URL_SCHEMES: [&str; 4] = ["https://", "http://", "wss://", "ws://"];

/// Shortest secret (query value, password, path segment) that counts; real
/// provider keys are far longer, and a shorter one would match ordinary words.
const MIN_SECRET_LEN: usize = 8;

/// Decides whether an error holds an upstream value, and rewrites text for the log.
#[derive(Clone, Debug)]
pub struct Redactor {
    /// Every configured upstream URL and host, longest first (log text only).
    bounded: Arc<Vec<String>>,
    /// Every configured secret (userinfo password, query value, path segment;
    /// each raw, percent-decoded and -encoded), ASCII-lowercased, longest first.
    secrets: Arc<Vec<String>>,
    /// Hosts and secrets, ASCII-lowercased: what makes an error leak.
    detect: Arc<Vec<String>>,
    /// `redact_keeps_revert_data`: a code-3 error keeps its clean `data`.
    keep_revert_data: bool,
}

impl Redactor {
    /// `upstreams` are the configured upstream values (full URLs). The fix is off.
    #[cfg(test)]
    pub fn new(upstreams: &[String]) -> Self {
        Self::with_revert_fix(upstreams, false)
    }

    /// As [`Redactor::new`]. With `revert_fix` on (`redact_keeps_revert_data`)
    /// the database name of a `postgres://` URL is not a secret, and a code-3
    /// error whose message leaks keeps its `data` when the data is clean.
    pub fn with_revert_fix(upstreams: &[String], revert_fix: bool) -> Self {
        let (mut bounded, mut secrets, mut hosts) = (Vec::new(), Vec::new(), Vec::new());
        for u in upstreams {
            let u = u.trim();
            if u.is_empty() {
                continue;
            }
            bounded.push(u.to_string());
            if let Some(h) = host_of(u) {
                bounded.push(h.to_string());
                hosts.push(h.to_ascii_lowercase());
            }
            for secret in secrets_of(u, revert_fix) {
                let decoded = percent_decode(&secret);
                let encoded = percent_encode(&decoded);
                secrets.extend([secret, decoded, encoded].map(|s| s.to_ascii_lowercase()));
            }
        }
        secrets.retain(|n| n.len() >= MIN_SECRET_LEN);
        let longest_first = |v: &mut Vec<String>| {
            v.retain(|n| !n.is_empty());
            v.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
            v.dedup();
        };
        longest_first(&mut bounded);
        longest_first(&mut secrets);
        let mut detect = [hosts, secrets.clone()].concat();
        longest_first(&mut detect);
        Self {
            bounded: Arc::new(bounded),
            secrets: Arc::new(secrets),
            detect: Arc::new(detect),
            keep_revert_data: revert_fix,
        }
    }

    /// True when `text` holds `://`, a configured host or a configured secret,
    /// as it stands or percent-decoded. Plain substring search: linear in the
    /// text for each configured value.
    fn leaks(&self, text: &str) -> bool {
        let holds = |t: &str| {
            let lower = t.to_ascii_lowercase();
            lower.contains("://") || self.detect.iter().any(|n| lower.contains(n.as_str()))
        };
        holds(text) || (text.contains('%') && holds(&percent_decode(text)))
    }

    /// True when any string, key or number inside the JSON value leaks.
    fn json_leaks(&self, v: &Value) -> bool {
        match v {
            Value::String(s) => self.leaks(s),
            Value::Number(n) => self.leaks(&n.to_string()),
            Value::Array(a) => a.iter().any(|x| self.json_leaks(x)),
            Value::Object(o) => o.iter().any(|(k, x)| self.leaks(k) || self.json_leaks(x)),
            _ => false,
        }
    }

    /// The text with every configured value, URL, userinfo and query-string
    /// credential replaced. Used for the log line only.
    pub fn redact(&self, text: &str) -> String {
        // Configured values first, wherever they appear: a key can be echoed
        // apart from its URL. The URL scan then takes the rest.
        let mut out = text.to_string();
        for n in self.bounded.iter() {
            out = replace_bounded(&out, n);
        }
        for n in self.secrets.iter() {
            out = replace_ignoring_case(&out, n);
        }
        let out = replace_urls(&out);
        let out = replace_userinfo(&out);
        replace_query_credentials(&out)
    }
}

/// Replaces every ASCII-case-insensitive match of `needle` (already lowercase).
fn replace_ignoring_case(s: &str, needle: &str) -> String {
    let lower = s.to_ascii_lowercase();
    let mut out = String::with_capacity(s.len());
    let mut cur = 0;
    for (p, _) in lower.match_indices(needle) {
        out.push_str(&s[cur..p]);
        out.push_str(UPSTREAM_PLACEHOLDER);
        cur = p + needle.len();
    }
    out.push_str(&s[cur..]);
    out
}

/// Replaces `needle` only where it is not part of a longer word or address:
/// a short host must not rewrite hex revert data, `10.0.0.1` must not match
/// inside `10.0.0.15`.
fn replace_bounded(s: &str, needle: &str) -> String {
    let b = s.as_bytes();
    let word = |c: u8| c.is_ascii_alphanumeric() || c == b'_' || c == b'-';
    let mut out = String::with_capacity(s.len());
    let mut cur = 0;
    for (p, _) in s.match_indices(needle) {
        let end = p + needle.len();
        let more_host =
            b.get(end) == Some(&b'.') && b.get(end + 1).is_some_and(|c| c.is_ascii_alphanumeric());
        // A percent escape (`%2F`) before the match is a boundary, not a word.
        let escape_before = p >= 3
            && b[p - 3] == b'%'
            && b[p - 2].is_ascii_hexdigit()
            && b[p - 1].is_ascii_hexdigit();
        // A configured URL that the text's URL continues past is left to its
        // host and secrets, so the URL scan still sees the scheme and takes it whole.
        let more_url =
            needle.contains("://") && b.get(end).is_some_and(|c| b"/?#&=%:@".contains(c));
        if p < cur
            || (p > 0 && word(b[p - 1]) && !escape_before)
            || b.get(end).is_some_and(|c| word(*c))
            || more_host
            || more_url
        {
            continue;
        }
        out.push_str(&s[cur..p]);
        out.push_str(UPSTREAM_PLACEHOLDER);
        cur = end;
    }
    out.push_str(&s[cur..]);
    out
}

/// The host of a URL: no scheme, no login before the `@`, no port and no path.
fn host_of(url: &str) -> Option<&str> {
    let rest = url.split_once("://")?.1;
    let authority = rest.split(['/', '?', '#']).next()?;
    let hostport = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    let host = if hostport.starts_with('[') {
        hostport
            .split_once(']')
            .map_or(hostport, |(h, _)| &hostport[..h.len() + 1])
    } else {
        hostport.split(':').next().unwrap_or(hostport)
    };
    (!host.is_empty()).then_some(host)
}

/// Secrets inside one configured URL: userinfo password, every path segment,
/// every query-string value.
/// With `skip_db_name`, the last path segment of a `postgres://` or
/// `postgresql://` URL (the database name) is left out.
fn secrets_of(url: &str, skip_db_name: bool) -> Vec<String> {
    let mut out = Vec::new();
    let Some((scheme, rest)) = url.split_once("://") else {
        return out;
    };
    let (authority, tail) = rest.split_at(rest.find(['/', '?', '#']).unwrap_or(rest.len()));
    if let Some((_, pass)) = authority
        .rsplit_once('@')
        .and_then(|(userinfo, _)| userinfo.split_once(':'))
    {
        out.push(pass.to_string());
    }
    let tail = tail.split('#').next().unwrap_or("");
    let (path, query) = tail.split_once('?').unwrap_or((tail, ""));
    let mut segments: Vec<&str> = path.split('/').collect();
    if skip_db_name
        && (scheme.eq_ignore_ascii_case("postgres") || scheme.eq_ignore_ascii_case("postgresql"))
    {
        segments.pop();
    }
    out.extend(segments.into_iter().map(String::from));
    out.extend(
        query
            .split('&')
            .filter_map(|kv| kv.split_once('='))
            .map(|(_, v)| v.to_string()),
    );
    out
}

fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let hex = |i: usize| b.get(i).and_then(|c| (*c as char).to_digit(16));
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match (b[i], hex(i + 1), hex(i + 2)) {
            (b'%', Some(h), Some(l)) => {
                out.push((h * 16 + l) as u8);
                i += 3;
            }
            (c, _, _) => {
                out.push(c);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn percent_encode(s: &str) -> String {
    s.bytes()
        .fold(String::with_capacity(s.len()), |mut out, c| {
            if c.is_ascii_alphanumeric() || b"-._~".contains(&c) {
                out.push(c as char);
            } else {
                out.push_str(&format!("%{c:02X}"));
            }
            out
        })
}

fn is_url_end(b: u8) -> bool {
    b.is_ascii_whitespace() || b.is_ascii_control() || b"\"<>}\\".contains(&b)
}

/// End of the URL that starts its authority at `end`. `)`, `'` and `]` belong
/// to the URL when more URL follows them (a bracketed IPv6 host, a path such as
/// `/a(b)'c`) and end it when they are trailing punctuation. One pass.
fn url_end(b: &[u8], mut end: usize) -> usize {
    let (mut authority, mut bracket) = (true, false);
    while end < b.len() {
        let c = b[end];
        if b[end..].starts_with(UPSTREAM_PLACEHOLDER.as_bytes()) {
            end += UPSTREAM_PLACEHOLDER.len();
            continue;
        }
        if authority {
            match c {
                b'[' => bracket = true,
                b']' if bracket => {
                    bracket = false;
                    end += 1;
                    continue;
                }
                b'/' | b'?' | b'#' => authority = false,
                _ => {}
            }
        }
        let stop = if matches!(c, b'\'' | b')' | b']') {
            !b.get(end + 1)
                .is_some_and(|n| n.is_ascii_alphanumeric() || b"/?&=%-_~#+".contains(n))
        } else {
            is_url_end(c)
        };
        if stop {
            break;
        }
        end += 1;
    }
    end
}

/// Every http, https, ws or wss URL becomes `<upstream>`. One linear pass over
/// the `://` separators; the text of an outside caller can hold many URLs.
fn replace_urls(s: &str) -> String {
    let lower = s.to_ascii_lowercase();
    let b = s.as_bytes();
    let mut out = String::with_capacity(s.len());
    let mut cur = 0;
    for (sep, _) in lower.match_indices("://") {
        if sep < cur {
            continue;
        }
        // The scheme is the entry whose letters end at this separator; a
        // scheme inside a word (`flows://`) is not a URL.
        let found = URL_SCHEMES.iter().find_map(|sc| {
            let start = (sep + 3).checked_sub(sc.len())?;
            let is_scheme = start >= cur
                && &lower.as_bytes()[start..sep + 3] == sc.as_bytes()
                && (start == 0 || !b[start - 1].is_ascii_alphanumeric());
            is_scheme.then_some(start)
        });
        let Some(start) = found else { continue };
        let end = url_end(b, sep + 3);
        out.push_str(&s[cur..start]);
        out.push_str(UPSTREAM_PLACEHOLDER);
        cur = end;
    }
    out.push_str(&s[cur..]);
    out
}

fn is_userinfo_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b"-._~%!$&*+,;=:".contains(&b)
}

/// A login and host outside a URL (a user name, a colon, a password, an `@`, a
/// host and perhaps a port) becomes `<upstream>`. A word before an `@` with no
/// `:` (an email address) is left alone.
fn replace_userinfo(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = String::with_capacity(s.len());
    let mut cur = 0;
    for (at, _) in s.match_indices('@') {
        let mut start = at;
        while start > cur && is_userinfo_byte(b[start - 1]) {
            start -= 1;
        }
        if start >= at || !b[start..at].contains(&b':') {
            continue;
        }
        let mut end = at + 1;
        while end < b.len() && (b[end].is_ascii_alphanumeric() || b"-._".contains(&b[end])) {
            end += 1;
        }
        if end < b.len() && b[end] == b':' {
            let digits = b[end + 1..]
                .iter()
                .take_while(|d| d.is_ascii_digit())
                .count();
            end += 1 + digits;
        }
        out.push_str(&s[cur..start]);
        out.push_str(UPSTREAM_PLACEHOLDER);
        cur = end;
    }
    out.push_str(&s[cur..]);
    out
}

fn is_value_end(b: u8) -> bool {
    b.is_ascii_whitespace() || b"&\"')]}\\,;#".contains(&b)
}

/// `name=value` for a credential name keeps the name and hides the value.
fn replace_query_credentials(s: &str) -> String {
    let lower = s.to_ascii_lowercase();
    let b = s.as_bytes();
    let mut out = String::with_capacity(s.len());
    let mut i = 0;
    while i < s.len() {
        let boundary = i == 0 || !(b[i - 1].is_ascii_alphanumeric() || b[i - 1] == b'_');
        let name = boundary
            .then(|| {
                CREDENTIAL_KEYS
                    .iter()
                    .find(|n| lower[i..].starts_with(**n) && b.get(i + n.len()) == Some(&b'='))
            })
            .flatten();
        if let Some(n) = name {
            let vstart = i + n.len() + 1;
            let mut vend = vstart;
            while vend < b.len() && !is_value_end(b[vend]) {
                vend += 1;
            }
            out.push_str(&s[i..vstart]);
            out.push_str(CREDENTIAL_PLACEHOLDER);
            i = vend;
        } else {
            let ch = s[i..].chars().next().expect("i is on a char boundary");
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    out
}

/// The largest prefix of `s` of at most `max` bytes that ends on a char boundary.
fn cut(s: &str, max: usize) -> &str {
    let mut end = max.min(s.len());
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// The error response replaced by [`REPLACEMENT_MESSAGE`] when its message or
/// data holds an upstream value, or the response itself when it does not.
fn redact_response(
    rp: MethodResponse,
    r: &Redactor,
    method: &str,
    id: Id<'static>,
) -> MethodResponse {
    // A subscription rejection is already on the socket; rebuilding it would
    // send the client a second reply.
    if !rp.is_error() || rp.is_subscription() {
        return rp;
    }
    let parsed = serde_json::from_str::<Value>(rp.as_result()).ok();
    let Some(err) = parsed.as_ref().and_then(|p| p.get("error")) else {
        tracing::warn!(
            method,
            "redact_upstream_errors: error response could not be parsed; sent as is"
        );
        return rp;
    };
    let message = err.get("message").and_then(Value::as_str).unwrap_or("");
    let data_leaks = err.get("data").is_some_and(|d| r.json_leaks(d));
    if !r.leaks(message) && !data_leaks {
        return rp;
    }
    let code = rp.as_error_code().unwrap_or(0);
    // The log keeps the message, redacted, as an escaped `str` field (a newline
    // cannot start a new log line) and cut to a fixed size. Redacted as written
    // first, then again once percent-decoded, so a secret in any encoded form
    // is found.
    let logged = r.redact(&percent_decode(&r.redact(message)));
    tracing::warn!(
        method,
        code,
        original_message = cut(&logged, LOG_MESSAGE_MAX),
        "proxy error held an upstream URL, host or credential; replaced before it left the proxy"
    );
    let ext = rp.extensions().clone();
    // A revert (code 3) keeps its data when the data itself is clean, so a wallet
    // can still decode the revert; only the message is replaced.
    let kept = (r.keep_revert_data && code == 3 && !data_leaks)
        .then(|| err.get("data").cloned())
        .flatten();
    MethodResponse::error(id, ErrorObjectOwned::owned(code, REPLACEMENT_MESSAGE, kept))
        .with_extensions(ext)
}

/// jsonrpsee RPC middleware: checks every error response when it holds a
/// [`Redactor`]; passes every response through untouched when it holds `None`.
#[derive(Clone)]
pub struct RedactMiddleware<S> {
    pub service: S,
    pub redactor: Option<Redactor>,
}

impl<'a, S> RpcServiceT<'a> for RedactMiddleware<S>
where
    S: RpcServiceT<'a> + Send + Sync + Clone + 'static,
{
    type Future = Pin<Box<dyn Future<Output = MethodResponse> + Send + 'a>>;

    fn call(&self, req: Request<'a>) -> Self::Future {
        let service = self.service.clone();
        let ctx = self
            .redactor
            .clone()
            .map(|r| (r, req.method.to_string(), req.id.clone().into_owned()));
        Box::pin(async move {
            let rp = service.call(req).await;
            match ctx {
                Some((r, method, id)) => redact_response(rp, &r, &method, id),
                None => rp,
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ApiError;
    use jsonrpsee::{
        server::{middleware::rpc::RpcServiceBuilder, ServerBuilder, ServerHandle},
        RpcModule,
    };

    // Inputs that carry a credential are built at run time, so that no source line holds a
    // URL or a key shaped like a real one.

    /// The made-up key of an upstream.
    const KEY: &str = "SECRET123";
    /// The made-up path credential of an upstream.
    const PATH_KEY: &str = "0123456789abcdef0123";

    /// A URL that carries the key in its query.
    fn api_key_url(scheme: &str, host: &str, key: &str) -> String {
        format!("{scheme}://{host}/?api-key={key}")
    }

    /// A URL with a login before the host.
    fn login_url(scheme: &str, user: &str, password: &str, rest: &str) -> String {
        format!("{scheme}://{user}:{password}@{rest}")
    }

    /// A UUID-shaped key, the form some providers use, made from a number. It starts with
    /// `0a`, so `%` in front of it reads as a percent escape.
    fn uuid_shaped_key() -> String {
        let hex = format!("{:032x}", 0x0a1b_2c3d_4e5f_6789_abcd_ef01_2345_6789_u128);
        [
            &hex[..8],
            &hex[8..12],
            &hex[12..16],
            &hex[16..20],
            &hex[20..],
        ]
        .join("-")
    }

    /// An upstream error whose text holds a keyed URL.
    fn leaky() -> String {
        format!(
            "upstream failed: {}",
            api_key_url("https", "example-rpc.invalid", KEY)
        )
    }

    fn plain() -> Redactor {
        Redactor::new(&[])
    }

    /// A keyed `solana.failover.urls` entry in the config reaches the redactor through
    /// `upstream_urls()`: an error that carries the url, its host or its key is replaced whole
    /// (message and data), the code is kept, and the log text has no key.
    #[test]
    fn a_keyed_failover_fallback_url_never_leaves_in_an_error() {
        let cfg: crate::config::ProxyConfig = serde_json::from_value(serde_json::json!({
            "solana": {
                "rpc_url": "http://localhost:8899",
                "commitment": "confirmed",
                "failover": {
                    "enabled": true,
                    "urls": [format!("https://fb-host.example.invalid/?{}={}", "api-key", "KEYED-CANARY-5")],
                },
            },
            "program_id": "RomeDbGQYbqomGVk13h9JkQHKoNWKB84Lw1ij9AtRXT",
            "chain_id": 1001,
            "payers": [],
            "proxy_host": "127.0.0.1:9090",
            "ethereum_storage": { "type": "in_memory" },
            "gas_price_mul": 1.0,
            "redact_upstream_errors": true,
        }))
        .expect("config must deserialize");
        let r = Redactor::with_revert_fix(&cfg.upstream_urls(), cfg.redact_keeps_revert_data);
        for text in [
            format!(
                "error sending request for url (https://fb-host.example.invalid/?{}={})",
                "api-key", "KEYED-CANARY-5"
            ),
            "request to fb-host.example.invalid timed out".to_string(),
            "bad key KEYED-CANARY-5".to_string(),
        ] {
            let text = text.as_str();
            for (message, data) in [(text, Some(text)), (text, None), ("fine", Some(text))] {
                let v = error_json(&r, message, data);
                assert_eq!(v["error"]["message"], REPLACEMENT_MESSAGE, "{text}");
                assert!(v["error"].get("data").is_none(), "{text}");
                let raw = v.to_string();
                for banned in ["KEYED-CANARY-5", "fb-host.example.invalid", "api-key"] {
                    assert!(!raw.contains(banned), "{banned} leaked for {text}: {raw}");
                }
            }
            let logged = r.redact(text);
            assert!(!logged.contains("KEYED-CANARY-5"), "{logged}");
        }
    }

    #[test]
    fn keyed_helius_url_is_replaced() {
        let t = plain().redact(
            "error sending request for url (https://mainnet.helius-rpc.com/?api-key=SECRET123)",
        );
        assert_eq!(t, "error sending request for url (<upstream>)");
    }

    #[test]
    fn keyed_quicknode_url_is_replaced() {
        let t = plain()
            .redact("GET https://rpc.provider.invalid/SECRET123/ failed");
        assert_eq!(t, "GET <upstream> failed");
    }

    #[test]
    fn ws_urls_are_replaced_in_any_case() {
        let t = plain().redact(&format!(
            "ws closed: WSS://node.invalid/ws?token={KEY} and ws://10.0.0.1:8900/x"
        ));
        assert_eq!(t, "ws closed: <upstream> and <upstream>");
    }

    #[test]
    fn userinfo_outside_a_url_is_replaced() {
        let t = plain().redact("connect to user:SECRET123@db.example:5432 refused");
        assert_eq!(t, "connect to <upstream> refused");
        assert_eq!(
            plain().redact(&login_url("https", "user", KEY, "host.invalid/x")),
            "<upstream>"
        );
    }

    #[test]
    fn query_credentials_are_hidden_in_any_case() {
        let t = plain()
            .redact("bad request: API_KEY=SECRET123&x=1 and Access_Token=SECRET123 and monkey=1");
        assert!(!t.contains("SECRET123"));
        assert!(t.contains("x=1") && t.contains("monkey=1"));
    }

    #[test]
    fn configured_upstreams_and_hosts_are_replaced_verbatim() {
        let url = login_url("postgres", "u", KEY, "db.keyed.invalid/app");
        let r = Redactor::new(std::slice::from_ref(&url));
        assert_eq!(
            r.redact(&format!("pool error for {url}")),
            "pool error for <upstream>"
        );
        assert_eq!(
            r.redact("dns lookup db.keyed.invalid failed"),
            "dns lookup <upstream> failed"
        );
    }

    #[test]
    fn text_without_a_url_is_unchanged() {
        let t = "Rome-EVM SDK error: out of gas, alice@example.com, key not found";
        assert_eq!(plain().redact(t), t);
    }

    #[test]
    fn redaction_is_idempotent() {
        let once = plain().redact(&leaky());
        assert_eq!(plain().redact(&once), once);
    }

    #[derive(Clone, Default)]
    struct LogBuf(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for LogBuf {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogBuf {
        type Writer = LogBuf;
        fn make_writer(&'a self) -> LogBuf {
            self.clone()
        }
    }

    fn redactor(upstreams: &[&str]) -> Redactor {
        Redactor::new(&upstreams.iter().map(|u| u.to_string()).collect::<Vec<_>>())
    }

    fn error_json(r: &Redactor, message: &str, data: Option<&str>) -> Value {
        error_json_code(r, -32000, message, data)
    }

    fn error_json_code(r: &Redactor, code: i32, message: &str, data: Option<&str>) -> Value {
        let rp = MethodResponse::error(Id::Number(1), ErrorObjectOwned::owned(code, message, data));
        let out = redact_response(rp, r, "m", Id::Number(1));
        serde_json::from_str(out.as_result()).unwrap()
    }

    /// The error is replaced whole, whether the text is in the message, in the
    /// data, or in both: fixed message, code kept, no data, no banned text.
    fn assert_replaced(upstreams: &[&str], text: &str, banned: &[&str]) {
        let r = redactor(upstreams);
        for (message, data) in [(text, Some(text)), (text, None), ("fine", Some(text))] {
            let v = error_json(&r, message, data);
            assert_eq!(v["error"]["message"], REPLACEMENT_MESSAGE, "{text}");
            assert_eq!(v["error"]["code"], -32000, "{text}");
            assert!(v["error"].get("data").is_none(), "{text}");
            let raw = v.to_string();
            for b in banned {
                assert!(!raw.contains(b), "{b} leaked for {text}: {raw}");
            }
        }
    }

    #[test]
    fn awkward_url_forms_are_replaced_whole() {
        // IPv6 host, a key echoed apart from its URL.
        let v6 = "https://[2001:db8::1]:8899/SECRET123";
        assert_replaced(&[], &format!("connect {v6} failed"), &["SECRET123", "2001:db8"]);
        assert_replaced(&[v6], &format!("connect {v6} failed"), &["SECRET123", "2001:db8"]);
        assert_replaced(&[], &format!("error ({v6}) refused"), &["SECRET123", "8899"]);
        assert_replaced(
            &[],
            "see 'https://x.invalid/a(b)c'd/e?k=SECRET123' now",
            &["SECRET123", "x.invalid"],
        );
        assert_replaced(
            &[&api_key_url("https", "rpc.invalid", KEY)],
            "Invalid API key: SECRET123",
            &["SECRET123"],
        );
        // Suffixes after a URL, a path credential, an
        // encoded credential in another case.
        assert_replaced(&[], "https://x.invalid/a):SECRET123", &["SECRET123"]);
        assert_replaced(
            &["https://rpc.invalid/rpc"],
            "https://rpc.invalid/rpc;SECRET123",
            &["SECRET123", "rpc.invalid"],
        );
        assert_replaced(
            &["https://rpc.invalid/SECRET123"],
            &format!("Rejected credential: {KEY}.invalid"),
            &["SECRET123"],
        );
        for echo in [
            "a%2fb%2bc9key",
            "a%2Fb%2Bc9key",
            "A%2FB%2bC9KEY",
            "a/b%2Bc9key",
            "a/b+c9key",
        ] {
            assert_replaced(
                &[&api_key_url("https", "rpc.invalid", "a%2Fb%2Bc9key")],
                &format!("Invalid API key: {echo}"),
                &[echo],
            );
        }
        // Percent-escaped URLs, a configured URL that the
        // text continues past.
        let keyed = api_key_url("https", "rpc.invalid", KEY);
        let other = api_key_url("https", "b.invalid", "K1abc");
        let three = [
            keyed.as_str(),
            "https://qn.invalid/0123456789abcdef0123/",
            other.as_str(),
        ];
        assert_replaced(
            &three,
            "redirect=https%3A%2F%2Frpc.invalid%2F%3Fapi-key%3DSECRET123 \
             https%3A%2F%2Fqn.invalid%2F0123456789abcdef0123%2F",
            &[KEY, PATH_KEY, "rpc.invalid", "qn.invalid"],
        );
        let two = ["https://rpc.invalid", other.as_str()];
        assert_replaced(
            &two,
            "(https://rpc.invalid/v2/OTHERKEY0123456789/x)",
            &["OTHERKEY0123456789", "rpc.invalid"],
        );
        assert_replaced(
            &two,
            &format!("{other}&sig=OTHERSIG"),
            &["OTHERSIG", "b.invalid"],
        );
        assert_replaced(&[], "(https://x.invalid/?api-key=OTHER): failed", &["OTHER", "x.invalid"]);
        // reqwest's own text, a bracketed URL.
        assert_replaced(
            &[],
            "error sending request for url (http://127.0.0.1:1/?api-key=SECRET123): \
             error trying to connect: tcp connect error",
            &["SECRET123", "127.0.0.1"],
        );
        assert_replaced(&[], "[https://x.invalid/a]: x", &["x.invalid"]);
        // A configured host alone, in any case; an encoded scheme alone.
        assert_replaced(
            &[&login_url("postgres", "u", "pw", "db.keyed.invalid/app")],
            "dns lookup DB.Keyed.Invalid failed",
            &["keyed"],
        );
        assert_replaced(&[], "go to https%3A%2F%2Fx.invalid", &["x.invalid"]);
    }

    fn fixed(upstreams: &[&str]) -> Redactor {
        Redactor::with_revert_fix(
            &upstreams.iter().map(|u| u.to_string()).collect::<Vec<_>>(),
            true,
        )
    }

    /// A Postgres URL with a password and a database name.
    fn pg_url(password: &str) -> String {
        login_url(
            "postgres",
            "u",
            password,
            "db.example.invalid/rome_database_name",
        )
    }

    /// A message holding the database name is replaced today and left alone once
    /// the fix is on; the password and host still count.
    #[test]
    fn the_database_name_is_a_secret_only_without_the_fix() {
        let text = "relation rome_database_name missing";
        assert_eq!(
            error_json(&redactor(&[&pg_url("pw")]), text, None)["error"]["message"],
            REPLACEMENT_MESSAGE
        );
        assert_eq!(error_json(&fixed(&[&pg_url("pw")]), text, None)["error"]["message"], text);
        let r = fixed(&[&pg_url("password1")]);
        assert_eq!(
            error_json(&r, "bad password password1", None)["error"]["message"],
            REPLACEMENT_MESSAGE
        );
        assert_eq!(
            error_json(&r, "host db.example.invalid down", None)["error"]["message"],
            REPLACEMENT_MESSAGE
        );
    }

    /// Only a postgres URL loses its last segment; the path of an https URL
    /// (an API key) still counts with the fix on.
    #[test]
    fn the_fix_keeps_an_https_path_key_secret() {
        let r = fixed(&["https://rpc.invalid/v2/APIKEY12345"]);
        assert_eq!(
            error_json(&r, "bad APIKEY12345", None)["error"]["message"],
            REPLACEMENT_MESSAGE
        );
    }

    /// A revert whose reason holds a URL keeps its data with the fix on and
    /// loses it without.
    #[test]
    fn a_revert_keeps_its_data_when_only_the_message_leaks() {
        let msg = "execution reverted: see https://x.invalid/docs";
        let v = error_json_code(&fixed(&[]), 3, msg, Some("0x08c379a0"));
        assert_eq!(v["error"]["code"], 3);
        assert_eq!(v["error"]["message"], REPLACEMENT_MESSAGE);
        assert_eq!(v["error"]["data"], "0x08c379a0");
        let v = error_json_code(&redactor(&[]), 3, msg, Some("0x08c379a0"));
        assert_eq!(v["error"]["message"], REPLACEMENT_MESSAGE);
        assert!(v["error"].get("data").is_none());
    }

    /// With the fix on, data is still dropped for other codes and when the data
    /// itself leaks.
    #[test]
    fn the_fix_drops_data_for_other_codes_and_for_leaking_data() {
        let r = fixed(&[]);
        let v = error_json_code(&r, -32000, "see https://x.invalid/", Some("0xdead"));
        assert!(v["error"].get("data").is_none());
        let v = error_json_code(&r, 3, "reverted", Some("see https://x.invalid/"));
        assert_eq!(v["error"]["message"], REPLACEMENT_MESSAGE);
        assert!(v["error"].get("data").is_none());
        // A clean error is untouched.
        let v = error_json_code(&r, 3, "reverted", Some("0xdead"));
        assert_eq!(v["error"]["message"], "reverted");
        assert_eq!(v["error"]["data"], "0xdead");
    }

    #[test]
    fn the_code_of_a_replaced_error_is_kept() {
        let r = redactor(&[]);
        for code in [-32603, 3, -32005, 0] {
            let v = error_json_code(&r, code, "see https://x.invalid/", None);
            assert_eq!(v["error"]["code"], code);
            assert_eq!(v["error"]["message"], REPLACEMENT_MESSAGE);
        }
    }

    #[test]
    fn a_secret_of_eight_characters_counts_and_seven_do_not() {
        let url = api_key_url("https", "rpc.invalid", "K8chars1");
        let r = redactor(&[&format!("{url}&x=K7char1")]);
        for text in ["bad key K8chars1", "bad key k8CHARS1"] {
            assert_eq!(error_json(&r, text, None)["error"]["message"], REPLACEMENT_MESSAGE);
        }
        assert_eq!(error_json(&r, "bad key K7char1", None)["error"]["message"], "bad key K7char1");
    }

    #[test]
    fn a_secret_in_nested_data_replaces_the_error() {
        let r = redactor(&[&api_key_url("https", "rpc.invalid", KEY)]);
        let rp = MethodResponse::error(
            Id::Number(1),
            ErrorObjectOwned::owned(
                -32000,
                "fine",
                Some(serde_json::json!({"a": [1, {"k": "x sEcReT123 y"}]})),
            ),
        );
        let out = redact_response(rp, &r, "m", Id::Number(1));
        assert!(out.as_result().contains(REPLACEMENT_MESSAGE));
        assert!(!out.as_result().contains("data"));
        let rp = MethodResponse::error(
            Id::Number(1),
            ErrorObjectOwned::owned(
                -32000,
                "fine",
                Some(serde_json::json!({"SECRET123": 1})),
            ),
        );
        let out = redact_response(rp, &r, "m", Id::Number(1));
        assert!(out.as_result().contains(REPLACEMENT_MESSAGE));
    }

    #[test]
    fn an_error_without_url_host_or_secret_is_unchanged() {
        let r = redactor(&[
            &api_key_url("https", "rpc.invalid", KEY),
            &login_url("postgres", "u", "pw", "h.invalid/d?sslmode=require"),
        ]);
        for text in [
            "Rome-EVM SDK error: out of gas, alice@example.com, key not found",
            "insufficient funds: require more gas",
            "execution reverted: 0xdeadbeef",
        ] {
            let rp = MethodResponse::error(
                Id::Number(1),
                ErrorObjectOwned::owned(-32000, text, Some(text)),
            );
            let before = rp.as_result().to_string();
            let out = redact_response(rp, &r, "m", Id::Number(1));
            assert_eq!(out.as_result(), before);
        }
    }

    #[test]
    fn matching_is_linear_in_the_message() {
        let r = redactor(&[
            &api_key_url("https", "rpc.invalid", KEY),
            "https://qn.invalid/0123456789abcdef0123/",
        ]);
        let started = std::time::Instant::now();
        // Near misses of a configured secret, plain and percent-encoded (~10 MB each).
        assert!(!r.leaks(&"SECRET12 ".repeat(1_200_000)));
        assert!(!r.leaks(&"%53ECRET12 ".repeat(1_000_000)));
        assert!(r.leaks(&format!("{}x%53ECRET123", "y".repeat(10_000_000))));
        assert!(
            started.elapsed() < std::time::Duration::from_secs(10),
            "{:?}",
            started.elapsed()
        );
    }

    fn capture<T>(f: impl FnOnce() -> T) -> (T, String) {
        let buf = LogBuf::default();
        let sub = tracing_subscriber::fmt()
            .with_writer(buf.clone())
            .with_ansi(false)
            .finish();
        let out = tracing::subscriber::with_default(sub, f);
        let text = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
        (out, text)
    }

    #[test]
    fn the_log_line_is_one_capped_line_with_no_configured_secret() {
        let r = redactor(&[&api_key_url("https", "rpc.invalid", KEY)]);
        let msg = format!(
            "x\nSECOND line SECRET123 sEcReT123 %53ECRET123 SECRET123.invalid \
             https://k.invalid/?key=K {}",
            "a".repeat(5_000)
        );
        let (_, text) = capture(|| error_json(&r, &msg, Some(msg.as_str())));
        assert_eq!(text.lines().count(), 1, "{text}");
        assert!(text.contains("\\n"), "{text}");
        assert!(text.contains("code=-32000"), "{text}");
        assert!(text.len() < 2_048 + 512, "{}", text.len());
        assert!(!text.to_ascii_lowercase().contains("secret123"), "{text}");
        assert!(!text.contains("k.invalid"), "{text}");
    }

    #[test]
    fn a_bare_percent_before_a_secret_does_not_hide_it_from_the_log() {
        let key = uuid_shaped_key();
        let r = redactor(&[format!("https://mainnet.helius-rpc.com/?api-key={key}").as_str()]);
        let msg = format!(
            "rate 100%{key} used, %30{} https%3A%2F%2Fmainnet.helius-rpc.com%2F",
            &key[1..]
        );
        let (v, text) = capture(|| error_json(&r, &msg, None));
        assert_eq!(v["error"]["message"], REPLACEMENT_MESSAGE);
        assert!(!text.contains(&key[2..]), "{text}");
        assert!(!text.contains("helius-rpc"), "{text}");
    }

    #[test]
    fn the_log_cut_keeps_whole_characters() {
        assert_eq!(cut("abc", 10), "abc");
        assert_eq!(cut("aé", 2), "a");
        assert_eq!(cut("éé", 3), "é");
        let r = redactor(&[]);
        let msg = format!("{} https://k.invalid/", "é".repeat(3_000));
        let (v, text) = capture(|| error_json(&r, &msg, None));
        assert_eq!(v["error"]["message"], REPLACEMENT_MESSAGE);
        assert_eq!(text.lines().count(), 1, "{text}");
    }

    #[test]
    fn a_10_mb_error_is_handled_fast() {
        let r = redactor(&[&login_url("postgres", "u", "pw", "db.keyed.invalid/app")]);
        let started = std::time::Instant::now();
        let (v, _) = capture(|| error_json(&r, &"http://a ".repeat(1_150_000), None));
        assert_eq!(v["error"]["message"], REPLACEMENT_MESSAGE);
        let (v, _) = capture(|| error_json(&r, &"db.keyed.invalid ".repeat(620_000), None));
        assert_eq!(v["error"]["message"], REPLACEMENT_MESSAGE);
        assert!(
            started.elapsed() < std::time::Duration::from_secs(30),
            "{:?}",
            started.elapsed()
        );
    }

    #[test]
    fn subscription_rejection_is_left_as_it_is() {
        let msg = "unsupported subscription kind: https://x.invalid/?api-key=K";
        let rp = MethodResponse::subscription_error(
            Id::Number(1),
            ErrorObjectOwned::owned(-32602, msg, None::<String>),
        );
        let out = redact_response(rp, &plain(), "eth_subscribe", Id::Number(1));
        assert!(out.is_subscription());
    }

    #[test]
    fn a_url_that_shares_a_configured_host_is_replaced_whole() {
        let r = Redactor::new(&["https://a.quiknode.pro/K1/".to_string()]);
        assert_eq!(
            r.redact("error sending request for url (https://a.quiknode.pro/K2/)"),
            "error sending request for url (<upstream>)"
        );
        let r = Redactor::new(&["https://mainnet.helius-rpc.com/?api-key=K1".to_string()]);
        assert_eq!(
            r.redact("ws error wss://mainnet.helius-rpc.com/?api-key=K2 closed"),
            "ws error <upstream> closed"
        );
    }

    #[test]
    fn many_urls_in_one_text_are_redacted_in_linear_time() {
        let started = std::time::Instant::now();
        let out = plain().redact(&"http://a ".repeat(100_000));
        assert!(!out.contains("http"));
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "{:?}",
            started.elapsed()
        );
    }

    #[test]
    fn a_scheme_inside_a_word_is_not_a_url() {
        assert_eq!(plain().redact("flows://x"), "flows://x");
    }

    #[test]
    fn short_hosts_do_not_touch_longer_words() {
        let r = Redactor::new(&["http://db/".to_string(), "http://10.0.0.1:8899".to_string()]);
        assert_eq!(
            r.redact("revert data 0xdeadbeef00db11"),
            "revert data 0xdeadbeef00db11"
        );
        assert_eq!(
            r.redact("peer 10.0.0.15 and 10.0.0.1."),
            "peer 10.0.0.15 and <upstream>."
        );
        assert_eq!(r.redact("host db failed"), "host <upstream> failed");
    }

    #[test]
    fn ipv6_host_urls_are_replaced_whole() {
        let url = "https://[2001:db8::1]:8899/SECRET123";
        let r = Redactor::new(&[url.to_string()]);
        assert_eq!(
            r.redact(&format!("connect {url} failed")),
            "connect <upstream> failed"
        );
        assert_eq!(
            plain().redact("error (https://[2001:db8::1]:8899/SECRET123) refused"),
            "error (<upstream>) refused"
        );
    }

    #[test]
    fn a_url_path_and_query_are_consumed_to_the_end() {
        assert_eq!(
            plain().redact("see https://x.invalid/a(b)c'd/e?k=1 now"),
            "see <upstream> now"
        );
    }

    #[test]
    fn a_configured_value_is_replaced_apart_from_its_url() {
        let r = Redactor::new(&[api_key_url("https", "rpc.invalid", KEY)]);
        assert_eq!(
            r.redact("Invalid API key: SECRET123"),
            "Invalid API key: <upstream>"
        );
        let r = Redactor::new(&["https://qn.invalid/0123456789abcdef0123/".to_string()]);
        assert_eq!(
            r.redact("bad key 0123456789abcdef0123 rejected"),
            "bad key <upstream> rejected"
        );
        let r = Redactor::new(&[login_url("https", "u", "pw-SECRET", "rpc.invalid/x")]);
        assert_eq!(
            r.redact("login pw-SECRET refused"),
            "login <upstream> refused"
        );
    }

    #[test]
    fn a_percent_encoded_or_decoded_value_is_replaced_in_both_forms() {
        let r = Redactor::new(&[api_key_url("https", "rpc.invalid", "a%2Fb%2Bc9key")]);
        assert_eq!(
            r.redact("echo a/b+c9key and a%2Fb%2Bc9key"),
            "echo <upstream> and <upstream>"
        );
    }

    #[test]
    fn percent_escapes_and_longer_urls_do_not_hide_a_configured_value() {
        let r = Redactor::new(&[
            api_key_url("https", "rpc.invalid", KEY),
            "https://qn.invalid/0123456789abcdef0123/".to_string(),
            api_key_url("https", "b.invalid", "K1abc"),
        ]);
        let t = r.redact(
            "redirect=https%3A%2F%2Frpc.invalid%2F%3Fapi-key%3DSECRET123 \
             https%3A%2F%2Fqn.invalid%2F0123456789abcdef0123%2F",
        );
        for banned in [
            "SECRET123",
            "0123456789abcdef0123",
            "rpc.invalid",
            "qn.invalid",
        ] {
            assert!(!t.contains(banned), "{banned} leaked: {t}");
        }
        let r = Redactor::new(&[
            "https://rpc.invalid".to_string(),
            api_key_url("https", "b.invalid", "K1abc"),
        ]);
        assert_eq!(
            r.redact("(https://rpc.invalid/v2/OTHERKEY0123456789/x)"),
            "(<upstream>)"
        );
        assert_eq!(
            r.redact(&format!(
                "{}&sig=OTHERSIG",
                api_key_url("https", "b.invalid", "K1abc")
            )),
            "<upstream>"
        );
        assert_eq!(
            plain().redact("(https://x.invalid/?api-key=OTHER): failed"),
            "(<upstream>): failed"
        );
    }

    async fn serve(redactor: Option<Redactor>) -> (std::net::SocketAddr, ServerHandle) {
        let rpc = ServerBuilder::default()
            .set_rpc_middleware(RpcServiceBuilder::new().layer_fn(move |service| {
                RedactMiddleware {
                    service,
                    redactor: redactor.clone(),
                }
            }))
            .build("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = rpc.local_addr().expect("addr");
        let mut module = RpcModule::new(());
        module
            .register_method("leaky", |_, _, _| {
                Err::<String, ErrorObjectOwned>(ErrorObjectOwned::owned(
                    -32000,
                    leaky(),
                    Some(leaky()),
                ))
            })
            .unwrap();
        module
            .register_method("refused", |_, _, _| {
                Err::<String, ErrorObjectOwned>(ErrorObjectOwned::owned(
                    -32000,
                    "bad",
                    None::<String>,
                ))
            })
            .unwrap();
        module
            .register_async_method("solana_refused", |_, _, _| async {
                let client = solana_client::nonblocking::rpc_client::RpcClient::new(api_key_url(
                    "http",
                    "127.0.0.1:1",
                    KEY,
                ));
                let err = client
                    .get_slot()
                    .await
                    .expect_err("nothing listens on port 1");
                Err::<u64, ErrorObjectOwned>(ApiError::from(err).into())
            })
            .unwrap();
        (addr, rpc.start(module))
    }

    async fn post(addr: std::net::SocketAddr, body: &str) -> String {
        reqwest::Client::new()
            .post(format!("http://{addr}/"))
            .header("content-type", "application/json")
            .body(body.to_string())
            .send()
            .await
            .expect("send")
            .text()
            .await
            .expect("body")
    }

    fn call(method: &str, id: u32) -> String {
        format!(r#"{{"jsonrpc":"2.0","id":{id},"method":"{method}","params":[]}}"#)
    }

    #[tokio::test]
    async fn middleware_replaces_a_leaky_error_whole() {
        let (addr, _h) = serve(Some(Redactor::new(&[api_key_url(
            "https",
            "example-rpc.invalid",
            KEY,
        )])))
        .await;
        let text = post(addr, &call("leaky", 1)).await;
        for banned in ["SECRET123", "example-rpc.invalid", "http"] {
            assert!(!text.contains(banned), "{banned} leaked: {text}");
        }
        let v: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(v["error"]["code"], -32000);
        assert_eq!(v["error"]["message"], REPLACEMENT_MESSAGE);
        assert!(v["error"].get("data").is_none());
        assert_eq!(v["id"], 1);
    }

    #[tokio::test]
    async fn middleware_covers_every_call_of_a_batch() {
        let (addr, _h) = serve(Some(plain())).await;
        let batch = format!(
            "[{},{},{}]",
            call("leaky", 1),
            call("refused", 2),
            call("nope", 3)
        );
        let text = post(addr, &batch).await;
        assert!(
            !text.contains("SECRET123") && !text.contains("example-rpc.invalid"),
            "{text}"
        );
        let v: Value = serde_json::from_str(&text).unwrap();
        let by_id = |id: u64| v.as_array().unwrap().iter().find(|e| e["id"] == id).unwrap();
        assert_eq!(by_id(1)["error"]["message"], REPLACEMENT_MESSAGE);
        assert_eq!(by_id(2)["error"]["message"], "bad");
        assert_eq!(by_id(3)["error"]["code"], -32601);
    }

    #[tokio::test]
    async fn middleware_off_passes_the_error_through_unchanged() {
        let (addr, _h) = serve(None).await;
        let v: Value = serde_json::from_str(&post(addr, &call("leaky", 1)).await).unwrap();
        assert_eq!(v["error"]["message"], leaky());
        assert_eq!(v["error"]["data"], leaky());
    }

    #[tokio::test]
    async fn solana_client_error_through_the_full_path_holds_no_key() {
        let (addr, _h) = serve(Some(plain())).await;
        let text = post(addr, &call("solana_refused", 1)).await;
        assert!(text.contains("\"error\""), "expected an error: {text}");
        assert!(!text.contains("SECRET123"), "{text}");
    }
}
