//! Producer-side fetch: HTTP fetch, HTML→text, digest, optional
//! worker-level summarization against a local inference server.

use std::sync::Arc;
use std::time::Duration;

use regex::Regex;
use serde_json::{json, Value};
use tokio::sync::Semaphore;

use crate::pipeline::{Fetcher, FetchOutcome, Job};

/// Cap on bytes read per response (spec §2.1 VRAM/RAM protection —
/// a runaway page must not OOM the producer pool).
pub const MAX_BODY_BYTES: u64 = 8 * 1024 * 1024;

pub struct HttpConfig {
    pub timeout: Duration,
    pub user_agent: String,
    pub max_body_bytes: u64,
    /// Idle connections kept per host (steal #4) — sized to the worker pool
    /// so every worker can reuse a warm connection, and never more held than
    /// the pool can use.
    pub pool_max_idle_per_host: usize,
}

pub struct HttpFetcher {
    client: reqwest::Client,
    cfg: HttpConfig,
}

impl HttpFetcher {
    pub fn new(cfg: HttpConfig) -> Self {
        let client = reqwest::Client::builder()
            .user_agent(cfg.user_agent.clone())
            .timeout(cfg.timeout)
            .connect_timeout(Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::default())
            .pool_max_idle_per_host(cfg.pool_max_idle_per_host)
            .build()
            .expect("reqwest client");
        Self { client, cfg }
    }
}

impl Fetcher for HttpFetcher {
    fn fetch<'a>(
        &'a self,
        job: &'a Job,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = FetchOutcome> + Send + 'a>> {
        Box::pin(async move { self.fetch_inner(job).await })
    }
}

impl HttpFetcher {
    async fn fetch_inner(&self, job: &Job) -> FetchOutcome {
        let mut resp = match self.client.get(&job.url).send().await {
            Ok(r) => r,
            Err(e) => {
                return FetchOutcome::Error {
                    message: e.to_string(),
                }
            }
        };
        let http_status = resp.status().as_u16();
        let content_type = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();

        // Read at most MAX_BODY_BYTES via chunk().
        let cap = self.cfg.max_body_bytes;
        let mut buf: Vec<u8> = Vec::new();
        let mut truncated = false;
        loop {
            match resp.chunk().await {
                Ok(Some(chunk)) => {
                    if buf.len() as u64 + chunk.len() as u64 > cap {
                        let room = cap.saturating_sub(buf.len() as u64) as usize;
                        buf.extend_from_slice(&chunk[..room]);
                        truncated = true;
                        break;
                    }
                    buf.extend_from_slice(&chunk);
                }
                Ok(None) => break,
                Err(e) => {
                    if buf.is_empty() {
                        return FetchOutcome::Error {
                            message: e.to_string(),
                        };
                    }
                    truncated = true;
                    break;
                }
            }
        }
        let bytes = buf.len() as u64;
        if !resp.status().is_success() {
            return FetchOutcome::Http { http_status, bytes };
        }

        let raw = String::from_utf8_lossy(&buf).into_owned();
        let text = if content_type.contains("html") || content_type.is_empty()
            || content_type.contains("xml")
            || content_type.contains("text")
        {
            strip_html(&raw, truncated)
        } else {
            collapse_ws(&raw)
        };
        FetchOutcome::Ok {
            http_status,
            bytes,
            text,
        }
    }
}

// ---------------------------------------------------------------- digest

/// Compact ring-buffer digest: title line + first `max_chars` of collapsed
/// text at a word boundary. Spec Constraint 2: 100–200 tokens through the
/// channel, full payload offloaded to SQLite.
pub fn make_digest(text: &str, max_chars: usize) -> String {
    let collapsed = collapse_ws(text);
    let mut out = String::new();
    if collapsed.is_empty() {
        return "(empty body)".to_string();
    }
    if collapsed.len() <= max_chars {
        out.push_str(&collapsed);
    } else {
        // cut at a word boundary
        let mut cut = max_chars;
        if let Some(space) = collapsed[..cut].rfind(' ') {
            if space > max_chars / 2 {
                cut = space;
            }
        }
        out.push_str(collapsed[..cut].trim_end());
        out.push(' ');
        out.push('…');
    }
    out
}

fn collapse_ws(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut last_space = false;
    for c in s.chars() {
        if c.is_whitespace() {
            if !last_space {
                out.push(' ');
                last_space = true;
            }
        } else {
            out.push(c);
            last_space = false;
        }
    }
    let t = out.trim().to_string();
    t
}

// ----------------------------------------------------------- html → text

fn script_re() -> &'static Regex {
    static RE: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();
    // No backreference: the `regex` crate doesn't support \1, and for a
    // dumb stripper closing at the first of the three tags is equivalent
    // on well-formed HTML.
    RE.get_or_init(|| {
        Regex::new(r"(?is)<(script|style|noscript)\b[^>]*>.*?</(?:script|style|noscript)\s*>").unwrap()
    })
}

fn comment_re() -> &'static Regex {
    static RE: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(?s)<!--.*?-->").unwrap())
}

fn title_re() -> &'static Regex {
    static RE: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?is)<title[^>]*>(.*?)</title\s*>").unwrap()
    })
}

fn tag_re() -> &'static Regex {
    static RE: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(?s)<[^>]+>").unwrap())
}

fn block_re() -> &'static Regex {
    static RE: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?i)</?(p|div|br|li|tr|h[1-6]|section|article|header|footer|blockquote|table|ul|ol)[^>]*>")
            .unwrap()
    })
}

/// Strip HTML to plain text. Returns (title, body). Not a readability
/// algorithm — a dumb stripper is the right tool: the orchestrator reads
/// the digest, and the full text is one `get_payload` call away.
pub fn strip_html(html: &str, truncated: bool) -> String {
    let title = title_re()
        .captures(html)
        .and_then(|c| c.get(1))
        .map(|m| collapse_ws(&decode_entities(m.as_str())))
        .filter(|t| !t.is_empty());

    let mut s = html.to_string();
    s = script_re().replace_all(&s, "").into_owned();
    s = comment_re().replace_all(&s, " ").into_owned();
    // block-level tags become spaces so words don't fuse
    s = block_re().replace_all(&s, " ").into_owned();
    s = tag_re().replace_all(&s, " ").into_owned();
    s = decode_entities(&s);
    let mut body = collapse_ws(&s);
    if let Some(t) = title {
        body = format!("[title: {t}]\n{body}");
    }
    if truncated {
        body.push_str("\n\n[body truncated at byte cap]");
    }
    body
}

fn decode_entities(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(i) = rest.find('&') {
        out.push_str(&rest[..i]);
        let after = &rest[i..];
        if let Some(semi) = after.find(';') {
            let (ent, consumed) = (&after[1..semi], semi + 1);
            let repl = match ent {
                "amp" => Some("&".to_string()),
                "lt" => Some("<".to_string()),
                "gt" => Some(">".to_string()),
                "quot" => Some("\"".to_string()),
                "apos" => Some("'".to_string()),
                "nbsp" => Some(" ".to_string()),
                _ if ent.starts_with('#') => {
                    let num = ent.trim_start_matches('#').to_string();
                    if let Some(cp) = num
                        .strip_prefix("x")
                        .or_else(|| num.strip_prefix("X"))
                        .and_then(|h| u32::from_str_radix(h, 16).ok())
                        .or_else(|| num.parse::<u32>().ok())
                    {
                        char::from_u32(cp).map(|c| c.to_string())
                    } else {
                        None
                    }
                }
                _ => None,
            };
            match repl {
                Some(r) => {
                    out.push_str(&r);
                    rest = &rest[i + consumed..];
                    continue;
                }
                None => {
                    out.push('&');
                    rest = &rest[i + 1..];
                    continue;
                }
            }
        } else {
            out.push('&');
            rest = &rest[i + 1..];
        }
    }
    out.push_str(rest);
    out
}

// ------------------------------------------------------------ summarizer

/// Optional worker-level summarization (spec §2.1): a lightweight local
/// model compresses the payload before it reaches the ring buffer, so raw
/// HTML never bloats the orchestrator's context. Talks OpenAI-compatible
/// `/v1/chat/completions` (llama.cpp server, etc.). Bounded by its own
/// slot semaphore so summarization doesn't stampede VRAM shared with the
/// interactive chat model.
pub struct Summarizer {
    client: reqwest::Client,
    base_url: String,
    model: String,
    max_tokens: u32,
    slots: Arc<Semaphore>,
}

impl Summarizer {
    pub fn new(
        base_url: &str,
        model: &str,
        max_tokens: u32,
        slots: usize,
        user_agent: &str,
    ) -> Self {
        let client = reqwest::Client::builder()
            .user_agent(user_agent.to_string())
            .timeout(Duration::from_secs(120))
            .build()
            .expect("reqwest summarizer client");
        Self {
            client,
            base_url: base_url.trim_end_matches('/').to_string(),
            model: model.to_string(),
            max_tokens,
            slots: Arc::new(Semaphore::new(slots.max(1))),
        }
    }

    /// Summarize `text` with respect to the job's task prompt. None on
    /// failure (caller falls back to the plain digest).
    pub async fn summarize(&self, job: &Job, text: &str, task_prompt: Option<&str>) -> Option<String> {
        let _permit = self.slots.acquire().await.ok()?;

        let head: String = text.chars().take(12_000).collect();
        let sys = match task_prompt {
            Some(p) => format!(
                "You are a pipeline summarizer. Summarize the document with respect to this task, \
                 in at most {max} tokens of plain prose (no markdown headings):\n\nTASK: {p}",
                max = self.max_tokens
            ),
            None => format!(
                "You are a pipeline summarizer. Summarize the document in at most {max} tokens of \
                 plain prose (no markdown headings).",
                max = self.max_tokens
            ),
        };
        let body = json!({
            "model": self.model,
            "temperature": 0.2,
            "max_tokens": self.max_tokens,
            "stream": false,
            "messages": [
                {"role": "system", "content": sys},
                {"role": "user", "content": format!("URL: {}\n\n{}", job.url, head)},
            ],
        });
        let url = format!("{}/v1/chat/completions", self.base_url);
        let result: Option<String> = match self.client.post(&url).json(&body).send().await {
            Ok(resp) => match resp.json::<Value>().await {
                Ok(v) => v
                    .pointer("/choices/0/message/content")
                    .and_then(|c| c.as_str())
                    .map(|s| collapse_ws(s)),
                Err(e) => {
                    crate::logln!("summarizer json parse failed job={}: {e}", job.id);
                    None
                }
            },
            Err(e) => {
                crate::logln!("summarizer request failed job={}: {e}", job.id);
                None
            }
        };
        result.filter(|s| !s.is_empty())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strip_html_removes_scripts_styles_and_decodes_entities() {
        // Regression: script_re used a \1 backreference; the regex crate
        // doesn't support them and every text fetch panicked mid-flight.
        let html = "<html><head><title>Hi &amp; Bye</title>\
                    <script>var x = 1;</script><style>b{color:red}</style>\
                    </head><body><p>First &lt;para&gt;</p>\
                    <p>Second&nbsp;para</p><!-- note --></body></html>";
        let out = strip_html(html, false);
        assert!(out.contains("[title: Hi & Bye]"), "title: {out}");
        assert!(out.contains("First <para>"), "entities: {out}");
        assert!(out.contains("Second para"), "nbsp: {out}");
        assert!(!out.contains("var x"), "script survived: {out}");
        assert!(!out.contains("color:red"), "style survived: {out}");
        assert!(!out.contains("note"), "comment survived: {out}");
    }

    #[test]
    fn digest_truncates_near_cap() {
        let text = "word ".repeat(500);
        let d = make_digest(&text, 100);
        assert!(d.chars().count() <= 106, "digest len {}", d.chars().count());
        assert!(d.ends_with('…'));
        let short = make_digest("tiny body", 100);
        assert_eq!(short, "tiny body");
    }
}