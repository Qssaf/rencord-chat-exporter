// SPDX-License-Identifier: MIT
// Ported from ChatExporter's index.tsx (Copyright (c) 2026 Vendicated and contributors).

//! The export formats for raw Discord message objects, with property access following the JavaScript
//! (`a || b` falls through on "", 0 and null) so a message renders the same way.

use std::fmt;
use std::sync::LazyLock;

use chrono::{DateTime, TimeZone, Utc};
use regex::{Captures, Regex};
use serde_json::Value;

use crate::{ChannelInfo, ExportError, Format};

const GROUPING_TIME_THRESHOLD_MS: i64 = 7 * 60 * 1000;

const HTML_HEADER_TEMPLATE: &str = include_str!("html_header.html");

pub const CSV_HEADER: &str = "MessageID,AuthorID,Author,Date,Content,Attachments,Reactions,Stickers,ReplyTo\n";

// ---- JavaScript value semantics -------------------------------------------------------------

/// `v?.a?.b`: `None` stands for `undefined`.
pub fn path<'a>(v: &'a Value, keys: &[&str]) -> Option<&'a Value> {
    keys.iter().try_fold(v, |cur, k| cur.get(k))
}

pub fn truthy(v: Option<&Value>) -> bool {
    match v {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(n)) => n.as_f64().is_some_and(|f| f != 0.0 && !f.is_nan()),
        Some(Value::String(s)) => !s.is_empty(),
        Some(Value::Array(_) | Value::Object(_)) => true,
    }
}

/// What a template literal prints for the value.
fn js_string(v: Option<&Value>) -> String {
    match v {
        None => "undefined".into(),
        Some(Value::Null) => "null".into(),
        Some(Value::Bool(b)) => b.to_string(),
        Some(Value::Number(n)) => js_number(n),
        Some(Value::String(s)) => s.clone(),
        Some(Value::Array(items)) => items.iter().map(|i| js_join_item(Some(i))).collect::<Vec<_>>().join(","),
        Some(Value::Object(_)) => "[object Object]".into(),
    }
}

fn js_number(n: &serde_json::Number) -> String {
    if n.is_i64() || n.is_u64() {
        return n.to_string();
    }
    match n.as_f64() {
        Some(f) if f.fract() == 0.0 && f.abs() < 1e21 => format!("{f:.0}"),
        Some(f) => f.to_string(),
        None => n.to_string(),
    }
}

/// `Array.prototype.join` prints null and undefined as "".
fn js_join_item(v: Option<&Value>) -> String {
    match v {
        None | Some(Value::Null) => String::new(),
        other => js_string(other),
    }
}

/// `a || b || ... || fallback`, printed.
fn js_or(candidates: &[Option<&Value>], fallback: &str) -> String {
    candidates.iter().find(|v| truthy(**v)).map_or_else(|| fallback.to_string(), |v| js_string(*v))
}

/// UTF-16 `.slice(0, n)`; a surrogate pair cut in half leaves U+FFFD, as encoding it would.
fn js_slice_utf16(s: &str, n: usize) -> String {
    let mut out = String::new();
    let mut units = 0;
    for c in s.chars() {
        let w = c.len_utf16();
        if units + w > n {
            if units < n {
                out.push('\u{FFFD}');
            }
            break;
        }
        out.push(c);
        units += w;
    }
    out
}

fn array(v: Option<&Value>) -> &[Value] {
    v.and_then(Value::as_array).map_or(&[], Vec::as_slice)
}

fn str_of(v: Option<&Value>) -> Option<&str> {
    v.and_then(Value::as_str)
}

// ---- Escaping ---------------------------------------------------------------------------------

pub fn sanitize_html(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + s.len() / 8);
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#039;"),
            '\n' => out.push_str("<br/>"),
            c => out.push(c),
        }
    }
    out
}

/// `sanitizeHtml(v)` on a property: `(str || "")` first.
fn sanitize_value(v: Option<&Value>) -> String {
    if truthy(v) {
        sanitize_html(&js_string(v))
    } else {
        String::new()
    }
}

/// For values the original put into attributes unescaped (ids, URLs, sizes).
fn escape_attr(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#039;"),
            c => out.push(c),
        }
    }
    out
}

/// An href/src from message data: only http(s) links, so a `javascript:` URL can't run when clicked.
fn url_attr(url: &str) -> String {
    let lower = url.get(..8).unwrap_or(url).to_ascii_lowercase();
    if lower.starts_with("https://") || lower.starts_with("http://") {
        escape_attr(url)
    } else {
        "#".into()
    }
}

/// A value inside a single-quoted JavaScript string inside a double-quoted attribute.
fn js_in_attr(s: &str) -> String {
    let js = s.replace('\\', "\\\\").replace('\'', "\\'").replace('\n', "\\n").replace('\r', "\\r");
    escape_attr(&js)
}

// ---- Dates and numbers --------------------------------------------------------------------------

/// A message's time, at JavaScript `Date` precision (milliseconds).
fn parse_time(msg: &Value, key: &str) -> Result<DateTime<Utc>, ExportError> {
    let raw = msg.get(key);
    let parsed = str_of(raw)
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .and_then(|t| Utc.timestamp_millis_opt(t.timestamp_millis()).single());
    parsed.ok_or_else(|| {
        ExportError::Fetch(format!("message {} has an invalid {key}: {}", js_string(msg.get("id")), js_string(raw)))
    })
}

/// en-US `toLocaleString()`: `3/5/2026, 7:04:09 AM`.
pub fn locale_date_time<Tz: TimeZone>(t: &DateTime<Tz>) -> String
where
    Tz::Offset: fmt::Display,
{
    t.format("%-m/%-d/%Y, %-I:%M:%S %p").to_string()
}

/// en-US `toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" })`: `07:04 AM`.
fn locale_short_time<Tz: TimeZone>(t: &DateTime<Tz>) -> String
where
    Tz::Offset: fmt::Display,
{
    t.format("%I:%M %p").to_string()
}

/// `toISOString()`: UTC, milliseconds, `Z`.
fn iso(t: &DateTime<Utc>) -> String {
    t.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()
}

/// en-US `toLocaleString()` for a count: `1,234,567`.
pub fn locale_number(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// `(size / 1024).toFixed(1)`, with toFixed's ties rounding up.
fn kib_one_decimal(size: &serde_json::Number) -> String {
    match size.as_u64() {
        Some(bytes) => {
            let tenths = (u128::from(bytes) * 20 + 1024) / 2048;
            format!("{}.{}", tenths / 10, tenths % 10)
        }
        None => format!("{:.1}", size.as_f64().unwrap_or(f64::NAN) / 1024.0),
    }
}

// ---- Markdown -----------------------------------------------------------------------------------

macro_rules! regex {
    ($name:ident, $re:literal) => {
        static $name: LazyLock<Regex> = LazyLock::new(|| Regex::new($re).expect(concat!("bad regex ", $re)));
    };
}

regex!(CODE_BLOCK, r"```(?:([a-zA-Z0-9_-]+)\n)?([\s\S]*?)```");
regex!(INLINE_CODE, r"`([^`\n]+)`");
regex!(CUSTOM_EMOJI, r"&lt;(a)?:([^:]+):([0-9]+)&gt;");
regex!(USER_MENTION, r"&lt;@!?([0-9]+)&gt;");
regex!(CHANNEL_MENTION, r"&lt;#([0-9]+)&gt;");
regex!(ROLE_MENTION, r"&lt;@&amp;([0-9]+)&gt;");
regex!(URL, r"(https?://[^\s<]+)");
regex!(SPOILER, r"\|\|([^|]+)\|\|");
regex!(BOLD, r"\*\*([^*]+)\*\*");
regex!(ITALIC_STAR, r"(^|[^*])\*([^*]+)\*");
regex!(ITALIC_UNDERSCORE, r"(^|[^_])_([^_]+)_");
regex!(UNDERLINE, r"__([^_]+)__");
regex!(STRIKE, r"~~([^~]+)~~");

const MENTION_STYLE: &str = "background: rgba(88, 101, 242, 0.15); color: #c9cdfb; padding: 0 4px; border-radius: 3px; font-weight: 500;";

fn replace(text: String, re: &Regex, f: impl FnMut(&Captures) -> String) -> String {
    let replaced = match re.replace_all(&text, f) {
        std::borrow::Cow::Owned(s) => Some(s),
        std::borrow::Cow::Borrowed(_) => None,
    };
    replaced.unwrap_or(text)
}

/// Discord markdown to HTML: code, custom emoji, mentions, links, spoilers, bold, italics,
/// underline and strikethrough, on top of [`sanitize_html`].
pub fn format_markdown(text: &str) -> String {
    if text.is_empty() {
        return String::new();
    }
    // NUL delimits the placeholders below, so none may come from the message itself.
    let mut formatted = sanitize_html(&text.replace('\0', "\u{FFFD}"));
    let mut tokens: Vec<String> = Vec::new();
    let mut save = |html: String| {
        let id = format!("\0TK{}\0", tokens.len());
        tokens.push(html);
        id
    };

    formatted = replace(formatted, &CODE_BLOCK, |c| {
        save(format!(r#"<pre style="background: rgba(0, 0, 0, 0.2); padding: 10px; border-radius: 4px; font-family: Consolas, monospace; font-size: 13px; margin: 6px 0; overflow-x: auto;"><code>{}</code></pre>"#, &c[2]))
    });
    formatted = replace(formatted, &INLINE_CODE, |c| {
        save(format!(r#"<code style="background: rgba(0, 0, 0, 0.2); padding: 2px 4px; border-radius: 3px; font-family: Consolas, monospace; font-size: 85%;">{}</code>"#, &c[1]))
    });
    formatted = replace(formatted, &CUSTOM_EMOJI, |c| {
        let ext = if c.get(1).is_some() { "gif" } else { "png" };
        let (name, id) = (&c[2], &c[3]);
        save(format!(r#"<img class="emoji" alt=":{name}:" title=":{name}:" src="https://cdn.discordapp.com/emojis/{id}.{ext}?size=48" onerror="this.onerror=null;this.src='https://cdn.discordapp.com/emojis/{id}.webp?size=48';" style="width: 22px; height: 22px; vertical-align: -4px; object-fit: contain;" />"#))
    });
    formatted = replace(formatted, &USER_MENTION, |_| save(format!(r#"<span style="{MENTION_STYLE}">@User</span>"#)));
    formatted = replace(formatted, &CHANNEL_MENTION, |_| save(format!(r#"<span style="{MENTION_STYLE}">#channel</span>"#)));
    formatted = replace(formatted, &ROLE_MENTION, |_| save(format!(r#"<span style="{MENTION_STYLE}">@role</span>"#)));
    formatted = replace(formatted, &URL, |c| {
        let url = &c[1];
        save(format!(r#"<a href="{url}" target="_blank" rel="noreferrer" style="color: #00a8fc; text-decoration: none;">{url}</a>"#))
    });

    formatted = replace(formatted, &SPOILER, |c| {
        format!(r#"<span style="background: #202225; color: transparent; border-radius: 3px; padding: 0 4px; cursor: pointer;" onclick="this.style.color='inherit';this.style.background='rgba(255,255,255,0.1)';">{}</span>"#, &c[1])
    });
    formatted = replace(formatted, &BOLD, |c| format!("<strong>{}</strong>", &c[1]));
    formatted = replace(formatted, &ITALIC_STAR, |c| format!("{}<em>{}</em>", &c[1], &c[2]));
    formatted = replace(formatted, &ITALIC_UNDERSCORE, |c| format!("{}<em>{}</em>", &c[1], &c[2]));
    formatted = replace(formatted, &UNDERLINE, |c| format!("<u>{}</u>", &c[1]));
    formatted = replace(formatted, &STRIKE, |c| format!("<s>{}</s>", &c[1]));

    for (i, html) in tokens.iter().enumerate() {
        formatted = formatted.replacen(&format!("\0TK{i}\0"), html, 1);
    }
    formatted
}

// ---- Grouping -----------------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct GroupAuthor {
    pub id: String,
    pub name: String,
    pub username: String,
    pub avatar_url: String,
    pub is_bot: bool,
}

#[derive(Clone, Debug)]
pub struct MessageGroup<'a, Tz: TimeZone> {
    pub author: GroupAuthor,
    pub first_timestamp: DateTime<Tz>,
    pub messages: Vec<&'a Value>,
}

fn avatar_url(author: Option<&Value>, size: u32) -> String {
    let avatar = author.and_then(|a| a.get("avatar"));
    if truthy(avatar) {
        let id = js_string(author.and_then(|a| a.get("id")));
        format!("https://cdn.discordapp.com/avatars/{id}/{}.png?size={size}", js_string(avatar))
    } else {
        "https://cdn.discordapp.com/embed/avatars/0.png".into()
    }
}

/// Consecutive messages by one author, each within 7 minutes of the group's first and on the
/// same day in `tz`, share a header.
pub fn group_messages<'a, Tz: TimeZone>(messages: &'a [Value], tz: &Tz) -> Result<Vec<MessageGroup<'a, Tz>>, ExportError> {
    let mut groups: Vec<MessageGroup<'a, Tz>> = Vec::new();
    for msg in messages {
        let time = parse_time(msg, "timestamp")?.with_timezone(tz);
        let author = msg.get("author");
        let get = |k: &str| author.and_then(|a| a.get(k));
        let author_id = js_or(&[get("id")], "unknown");

        let continues = groups.last().is_some_and(|g| {
            g.author.id == author_id
                && (time.timestamp_millis() - g.first_timestamp.timestamp_millis()).abs() <= GROUPING_TIME_THRESHOLD_MS
                && time.date_naive() == g.first_timestamp.date_naive()
        });
        if continues {
            groups.last_mut().expect("checked above").messages.push(msg);
            continue;
        }
        groups.push(MessageGroup {
            author: GroupAuthor {
                id: author_id,
                name: js_or(&[get("global_name"), get("username")], "Unknown"),
                username: js_or(&[get("username")], "unknown"),
                avatar_url: avatar_url(author, 64),
                is_bot: truthy(get("bot")),
            },
            first_timestamp: time,
            messages: vec![msg],
        });
    }
    Ok(groups)
}

// ---- HTML ---------------------------------------------------------------------------------------

/// The page up to the start of the chat log: Discord-like CSS and the reply-jump script.
pub fn render_html_header(channel_name: &str, channel_id: &str, is_dark: bool) -> String {
    let name = sanitize_html(channel_name);
    let mut out = String::with_capacity(HTML_HEADER_TEMPLATE.len() + 256);
    let mut rest = HTML_HEADER_TEMPLATE;
    while let Some(at) = rest.find("${") {
        out.push_str(&rest[..at]);
        let end = rest[at..].find('}').expect("html_header.html has an unclosed placeholder") + at;
        out.push_str(header_value(&rest[at + 2..end], is_dark, &name, channel_id));
        rest = &rest[end + 1..];
    }
    out.push_str(rest);
    out
}

fn header_value<'a>(key: &str, is_dark: bool, name: &'a str, channel_id: &'a str) -> &'a str {
    let pick = |dark: &'static str, light: &'static str| if is_dark { dark } else { light };
    match key {
        "bg" => pick("#36393e", "#ffffff"),
        "fg" => pick("#dcddde", "#23262a"),
        "authorColor" => pick("#ffffff", "#2f3136"),
        "linkColor" => pick("#00aff4", "#0068e0"),
        "subText" => pick("#a3a6aa", "#5e6772"),
        "borderCol" => pick("rgba(255, 255, 255, 0.1)", "#eceeef"),
        "hoverBg" => pick("#32353b", "#fafafa"),
        "embedBg" => pick("rgba(46, 48, 54, 0.3)", "rgba(249, 249, 249, 0.3)"),
        "embedBorder" => pick("rgba(46, 48, 54, 0.6)", "rgba(204, 204, 204, 0.3)"),
        "reactionBg" => pick("#2f3136", "#f2f3f5"),
        "sanitizeHtml(channelName)" => name,
        "channelId" => channel_id,
        other => panic!("html_header.html uses an unknown placeholder ${{{other}}}"),
    }
}

fn render_attachment(att: &Value) -> String {
    let content_type = str_of(att.get("content_type"));
    let filename = js_string(att.get("filename")).to_ascii_lowercase();
    let has_ext = |exts: &[&str]| exts.iter().any(|e| filename.ends_with(&format!(".{e}")));
    let is_img = content_type.is_some_and(|t| t.starts_with("image/")) || has_ext(&["png", "jpg", "jpeg", "gif", "webp"]);
    let is_vid = content_type.is_some_and(|t| t.starts_with("video/")) || has_ext(&["mp4", "webm", "mov"]);
    let is_audio = content_type.is_some_and(|t| t.starts_with("audio/")) || has_ext(&["mp3", "ogg", "wav"]);
    let url = url_attr(&js_string(att.get("url")));
    let name = sanitize_value(att.get("filename"));

    if is_img {
        return format!(
            r#"
                    <div class="chatlog__attachment">
                        <a href="{url}" target="_blank">
                            <img class="chatlog__attachment-media" src="{url}" alt="{name}" loading="lazy" />
                        </a>
                    </div>"#
        );
    }
    if is_vid || is_audio {
        let (tag, default_type) = if is_vid { ("video", "video/mp4") } else { ("audio", "audio/ogg") };
        let kind = escape_attr(&js_or(&[att.get("content_type")], default_type));
        return format!(
            r#"
                    <div class="chatlog__attachment">
                        <{tag} class="chatlog__attachment-media" controls>
                            <source src="{url}" type="{kind}" />
                        </{tag}>
                    </div>"#
        );
    }
    let size = match att.get("size") {
        Some(Value::Number(n)) if truthy(att.get("size")) => format!("{} KB", kib_one_decimal(n)),
        other if truthy(other) => escape_attr(&format!("{} KB", js_string(other))),
        _ => String::new(),
    };
    format!(
        r#"
                <div class="chatlog__attachment-generic">
                    <div class="chatlog__attachment-generic-name"><a href="{url}" target="_blank">{name}</a></div>
                    <div class="chatlog__attachment-generic-size">{size}</div>
                </div>"#
    )
}

fn render_embed(em: &Value) -> String {
    let get = |keys: &[&str]| path(em, keys);
    if truthy(get(&["video", "url"])) {
        let width = escape_attr(&js_or(&[get(&["video", "width"])], "400"));
        let height = escape_attr(&js_or(&[get(&["video", "height"])], "300"));
        let src = url_attr(&js_string(get(&["video", "url"])));
        return format!(
            r#"
                    <div class="chatlog__embed">
                        <video class="chatlog__embed-generic-gifv" width="{width}" height="{height}" autoplay loop muted playsinline controls>
                            <source src="{src}" />
                        </video>
                    </div>"#
        );
    }

    let img_url = [get(&["image", "url"]), get(&["thumbnail", "url"])].into_iter().find(|v| truthy(*v)).flatten();
    let kind = str_of(get(&["type"]));
    if kind == Some("image") || kind == Some("gifv") || (img_url.is_some() && !truthy(get(&["title"])) && !truthy(get(&["description"]))) {
        let target = url_attr(&js_string(img_url.or(get(&["url"]))));
        return format!(
            r#"
                    <div class="chatlog__embed">
                        <a href="{target}" target="_blank">
                            <img class="chatlog__embed-generic-image" src="{target}" loading="lazy" alt="Embedded image" />
                        </a>
                    </div>"#
        );
    }

    let title = if truthy(get(&["title"])) {
        let href = match get(&["url"]) {
            url if truthy(url) => url_attr(&js_string(url)),
            _ => "#".into(),
        };
        format!(r#"<div class="chatlog__embed-title"><a href="{href}" target="_blank">{}</a></div>"#, sanitize_value(get(&["title"])))
    } else {
        String::new()
    };
    let desc = if truthy(get(&["description"])) {
        format!(r#"<div class="chatlog__embed-description">{}</div>"#, format_markdown(&js_string(get(&["description"]))))
    } else {
        String::new()
    };
    let color = match get(&["color"]) {
        c if !truthy(c) => "202225".to_string(),
        Some(Value::Number(n)) if n.as_u64().is_some() => format!("{:06x}", n.as_u64().expect("checked")),
        Some(Value::Number(n)) if n.as_i64().is_some() => format!("{:0>6}", format!("-{:x}", n.as_i64().expect("checked").unsigned_abs())),
        other => escape_attr(&format!("{:0>6}", js_string(other))),
    };
    let has_image = truthy(get(&["image", "url"]));
    let embed_img = if has_image {
        format!(
            r#"<div class="chatlog__embed-images chatlog__embed-images--single"><img class="chatlog__embed-image" src="{}" loading="lazy" /></div>"#,
            url_attr(&js_string(get(&["image", "url"])))
        )
    } else {
        String::new()
    };
    let embed_thumb = if truthy(get(&["thumbnail", "url"])) && !has_image {
        format!(r#"<img class="chatlog__embed-thumbnail" src="{}" loading="lazy" />"#, url_attr(&js_string(get(&["thumbnail", "url"]))))
    } else {
        String::new()
    };
    format!(
        r#"
                <div class="chatlog__embed">
                    <div class="chatlog__embed-color-pill" style="background-color: #{color};"></div>
                    <div class="chatlog__embed-content-container">
                        <div class="chatlog__embed-content">
                            <div class="chatlog__embed-text">
                                {title}
                                {desc}
                                {embed_img}
                            </div>
                            {embed_thumb}
                        </div>
                    </div>
                </div>"#
    )
}

fn render_reaction(r: &Value) -> String {
    let emoji = r.get("emoji");
    let emoji_get = |k: &str| emoji.and_then(|e| e.get(k));
    let elem = if truthy(emoji_get("id")) {
        let id = js_string(emoji_get("id"));
        let ext = if truthy(emoji_get("animated")) { "gif" } else { "png" };
        format!(
            r#"<img class="chatlog__emoji chatlog__emoji--small" src="{}" alt="{}" onerror="this.onerror=null;this.src='https://cdn.discordapp.com/emojis/{}.webp?size=32';" />"#,
            escape_attr(&format!("https://cdn.discordapp.com/emojis/{id}.{ext}?size=32")),
            sanitize_value(emoji_get("name")),
            js_in_attr(&id)
        )
    } else {
        format!("<span>{}</span>", sanitize_html(&js_or(&[emoji_get("name")], "👍")))
    };
    format!(
        r#"
                    <div class="chatlog__reaction">
                        {elem}
                        <span class="chatlog__reaction-count">{}</span>
                    </div>"#,
        sanitize_html(&js_string(r.get("count")))
    )
}

fn render_message<Tz: TimeZone>(group: &MessageGroup<'_, Tz>, msg: &Value, is_first: bool, tz: &Tz) -> Result<String, ExportError>
where
    Tz::Offset: fmt::Display,
{
    let date = parse_time(msg, "timestamp")?.with_timezone(tz);
    let full_timestamp = locale_date_time(&date);
    let short_timestamp = locale_short_time(&date);
    let author = msg.get("author");
    let author_get = |k: &str| author.and_then(|a| a.get(k));
    let author_name = js_or(&[author_get("global_name"), author_get("username")], "Unknown");
    let username = js_or(&[author_get("username")], "unknown");
    let content = if truthy(msg.get("content")) { format_markdown(&js_string(msg.get("content"))) } else { String::new() };
    let referenced = msg.get("referenced_message");
    let has_reference = truthy(msg.get("message_reference"));
    let msg_id = escape_attr(&js_string(msg.get("id")));

    let edited_html = if truthy(msg.get("edited_timestamp")) {
        let edited = parse_time(msg, "edited_timestamp")?.with_timezone(tz);
        format!(r#"<span class="chatlog__edited-timestamp" title="{}">(edited)</span>"#, locale_date_time(&edited))
    } else {
        String::new()
    };

    let aside_html = if is_first {
        let reply_symbol = if truthy(referenced) || has_reference { r#"<div class="chatlog__reply-symbol"></div>"# } else { "" };
        format!(
            r#"
            <div class="chatlog__message-aside">
                {reply_symbol}
                <img class="chatlog__avatar" src="{}" alt="{}" loading="lazy" />
            </div>"#,
            url_attr(&group.author.avatar_url),
            sanitize_html(&username)
        )
    } else {
        format!(
            r#"
            <div class="chatlog__message-aside">
                <div class="chatlog__short-timestamp" title="{full_timestamp}">{short_timestamp}</div>
            </div>"#
        )
    };

    let reply_html = if let Some(reference) = referenced.filter(|r| truthy(Some(*r))) {
        let ref_author = reference.get("author");
        let ref_get = |k: &str| ref_author.and_then(|a| a.get(k));
        let ref_name = js_or(&[ref_get("global_name"), ref_get("username")], "Unknown");
        let ref_avatar = avatar_url(ref_author, 32);
        let ref_text = if truthy(reference.get("content")) { js_string(reference.get("content")) } else { String::new() };
        let mut ref_content = sanitize_html(&js_slice_utf16(&ref_text, 140));
        if ref_content.is_empty() {
            ref_content = "Click to see attachment".into();
        }
        let ref_content = replace(ref_content, &CUSTOM_EMOJI, |c| {
            let ext = if c.get(1).is_some() { "gif" } else { "png" };
            let (name, id) = (&c[2], &c[3]);
            format!(r#"<img class="emoji" alt=":{name}:" title=":{name}:" src="https://cdn.discordapp.com/emojis/{id}.{ext}?size=32" onerror="this.onerror=null;this.src='https://cdn.discordapp.com/emojis/{id}.webp?size=32';" style="width: 16px; height: 16px; vertical-align: -2px; object-fit: contain;" />"#)
        });
        format!(
            r#"
            <div class="chatlog__reply">
                <img class="chatlog__reply-avatar" src="{}" alt="Avatar" loading="lazy" />
                <div class="chatlog__reply-author">{}</div>
                <div class="chatlog__reply-content">
                    <span class="chatlog__reply-link" onclick="scrollToMessage(event, '{}')">{ref_content}</span>
                </div>
            </div>"#,
            url_attr(&ref_avatar),
            sanitize_html(&ref_name),
            js_in_attr(&js_string(reference.get("id")))
        )
    } else if has_reference {
        r#"
            <div class="chatlog__reply">
                <div class="chatlog__reply-author" style="color: var(--text-muted, #949ba4); font-style: italic;">
                    Replied to a message / status
                </div>
            </div>"#
            .to_string()
    } else {
        String::new()
    };

    let header_html = if is_first {
        let bot_tag = if truthy(author_get("bot")) { r#"<span class="chatlog__author-tag">BOT</span>"# } else { "" };
        format!(
            r##"
            <div class="chatlog__header">
                <span class="chatlog__author" title="{}" data-user-id="{}">{}</span>
                {bot_tag}
                <span class="chatlog__timestamp" title="{full_timestamp}"><a href="#chatlog__message-container-{msg_id}">{full_timestamp}</a></span>
            </div>"##,
            sanitize_html(&username),
            escape_attr(&group.author.id),
            sanitize_html(&author_name)
        )
    } else {
        String::new()
    };

    let attachments_html: String = array(msg.get("attachments")).iter().map(render_attachment).collect();
    let stickers_html: String = array(msg.get("sticker_items"))
        .iter()
        .map(|st| {
            format!(
                r#"
            <div class="chatlog__sticker" title="{}">
                <img class="chatlog__sticker--media" src="https://media.discordapp.net/stickers/{}.png?size=160" alt="Sticker" />
            </div>"#,
                sanitize_value(st.get("name")),
                escape_attr(&js_string(st.get("id")))
            )
        })
        .collect();
    let embeds_html: String = array(msg.get("embeds")).iter().map(render_embed).collect();
    let reactions = array(msg.get("reactions"));
    let reactions_html = if reactions.is_empty() {
        String::new()
    } else {
        let items: String = reactions.iter().map(render_reaction).collect();
        format!("\n            <div class=\"chatlog__reactions\">{items}</div>")
    };

    let content_html = if content.is_empty() {
        String::new()
    } else {
        format!(r#"<div class="chatlog__content chatlog__markdown"><span class="chatlog__markdown-preserve">{content}</span>{edited_html}</div>"#)
    };
    Ok(format!(
        r#"
        <div id="chatlog__message-container-{msg_id}" class="chatlog__message-container" data-message-id="{msg_id}">
            <div class="chatlog__message">
                {aside_html}
                <div class="chatlog__message-primary">
                    {reply_html}
                    {header_html}
                    {content_html}
                    {attachments_html}
                    {stickers_html}
                    {embeds_html}
                    {reactions_html}
                </div>
            </div>
        </div>"#
    ))
}

pub fn render_html_message_group<Tz: TimeZone>(group: &MessageGroup<'_, Tz>, tz: &Tz) -> Result<String, ExportError>
where
    Tz::Offset: fmt::Display,
{
    let mut messages_html = String::new();
    for (i, msg) in group.messages.iter().enumerate() {
        messages_html.push_str(&render_message(group, msg, i == 0, tz)?);
    }
    Ok(format!(
        r#"
    <div class="chatlog__message-group">
        {messages_html}
    </div>"#
    ))
}

pub fn render_html_footer<Tz: TimeZone>(total: u64, exported_at: &DateTime<Tz>) -> String
where
    Tz::Offset: fmt::Display,
{
    format!(
        "\n</div>\n<div class=\"postamble\">\n    Exported {} messages • {}\n</div>\n</body>\n</html>",
        locale_number(total),
        locale_date_time(exported_at)
    )
}

// ---- JSON, CSV, plain text ----------------------------------------------------------------------

fn json(v: &Value) -> Result<String, ExportError> {
    serde_json::to_string(v).map_err(|e| ExportError::Io(e.into()))
}

pub fn json_header(channel: &ChannelInfo) -> String {
    let name = serde_json::to_string(&channel.name).expect("a string always serializes");
    format!("{{\n  \"channel\": {{\"id\":\"{}\",\"name\":{name}}},\n  \"messages\": [\n", channel.id)
}

pub fn json_footer(total: u64) -> String {
    format!("\n  ],\n  \"messageCount\": {total}\n}}\n")
}

fn csv_field(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

fn joined(items: &[Value], sep: &str, f: impl Fn(&Value) -> String) -> String {
    items.iter().map(f).collect::<Vec<_>>().join(sep)
}

fn csv_row(msg: &Value) -> Result<String, ExportError> {
    let author = msg.get("author");
    let author_get = |k: &str| author.and_then(|a| a.get(k));
    let fields = [
        js_or(&[msg.get("id")], ""),
        js_or(&[author_get("id")], ""),
        js_or(&[author_get("global_name"), author_get("username")], ""),
        iso(&parse_time(msg, "timestamp")?),
        js_or(&[msg.get("content")], ""),
        joined(array(msg.get("attachments")), " ", |a| js_join_item(a.get("url"))),
        joined(array(msg.get("reactions")), " ", |r| {
            format!("{}:{}", js_string(path(r, &["emoji", "name"])), js_string(r.get("count")))
        }),
        joined(array(msg.get("sticker_items")), " ", |s| js_join_item(s.get("name"))),
        js_or(&[path(msg, &["referenced_message", "id"])], ""),
    ];
    Ok(fields.iter().map(|f| csv_field(f)).collect::<Vec<_>>().join(","))
}

fn plain_text_row(msg: &Value) -> Result<String, ExportError> {
    let author = msg.get("author");
    let author_get = |k: &str| author.and_then(|a| a.get(k));
    let name = js_or(&[author_get("global_name"), author_get("username")], "Unknown");
    let date = parse_time(msg, "timestamp")?.format("%Y-%m-%d %H:%M:%S");
    let mut text = format!("[{date}] {name}: {}", js_or(&[msg.get("content")], ""));
    let attachments = array(msg.get("attachments"));
    if !attachments.is_empty() {
        text.push_str(&format!("\n  [Attachments: {}]", joined(attachments, ", ", |a| js_join_item(a.get("url")))));
    }
    Ok(text)
}

pub fn plain_text_header<Tz: TimeZone>(channel: &ChannelInfo, exported_at: &DateTime<Tz>) -> String
where
    Tz::Offset: fmt::Display,
{
    format!(
        "====================================================\nChannel: {} ({})\nExport Date: {}\n====================================================\n\n",
        channel.name,
        channel.id,
        locale_date_time(exported_at)
    )
}

/// One flush of the write buffer: what goes between the header and the footer for these messages.
pub fn render_chunk<Tz: TimeZone>(format: Format, messages: &[Value], is_first_batch: bool, tz: &Tz) -> Result<String, ExportError>
where
    Tz::Offset: fmt::Display,
{
    match format {
        Format::HtmlDark | Format::HtmlLight => {
            let groups = group_messages(messages, tz)?;
            let rendered = groups.iter().map(|g| render_html_message_group(g, tz)).collect::<Result<Vec<_>, _>>()?;
            Ok(rendered.join("\n"))
        }
        Format::Json => {
            let rows = messages.iter().map(|m| json(m).map(|j| format!("    {j}"))).collect::<Result<Vec<_>, _>>()?;
            Ok(format!("{}{}", if is_first_batch { "" } else { ",\n" }, rows.join(",\n")))
        }
        Format::Csv => {
            let rows = messages.iter().map(csv_row).collect::<Result<Vec<_>, _>>()?;
            Ok(rows.join("\n") + "\n")
        }
        Format::PlainText => {
            let rows = messages.iter().map(plain_text_row).collect::<Result<Vec<_>, _>>()?;
            Ok(rows.join("\n") + "\n")
        }
    }
}

#[cfg(test)]
mod tests;
