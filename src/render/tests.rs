// SPDX-License-Identifier: MIT

use chrono::{FixedOffset, TimeZone, Utc};
use serde_json::json;

use super::*;

#[test]
fn sanitize_html_escapes_markup_and_keeps_line_breaks() {
    assert_eq!(sanitize_html("<script>alert('x') & \"y\"</script>\nz"), "&lt;script&gt;alert(&#039;x&#039;) &amp; &quot;y&quot;&lt;/script&gt;<br/>z");
}

#[test]
fn markdown_basics() {
    assert_eq!(format_markdown(""), "");
    assert_eq!(format_markdown("**b** *i* _u_ __l__ ~~s~~"), "<strong>b</strong> <em>i</em> <em>u</em> <u>l</u> <s>s</s>");
    assert_eq!(
        format_markdown("||boo||"),
        r#"<span style="background: #202225; color: transparent; border-radius: 3px; padding: 0 4px; cursor: pointer;" onclick="this.style.color='inherit';this.style.background='rgba(255,255,255,0.1)';">boo</span>"#
    );
    // Code is escaped and shielded from the other passes.
    assert_eq!(
        format_markdown("`**<x>**`"),
        r#"<code style="background: rgba(0, 0, 0, 0.2); padding: 2px 4px; border-radius: 3px; font-family: Consolas, monospace; font-size: 85%;">**&lt;x&gt;**</code>"#
    );
    assert!(format_markdown("```rs\nfn x() {}\n```").starts_with(r#"<pre style="#));
    assert!(format_markdown("```rs\nfn x() {}\n```").contains("<code>rs<br/>fn x() {}<br/></code>"));
    let link = format_markdown("see https://a.example/x_y_z and <@123> <#4> <@&5>");
    assert!(link.contains(r#"<a href="https://a.example/x_y_z" target="_blank""#), "{link}");
    assert!(link.contains(">@User</span>") && link.contains(">#channel</span>") && link.contains(">@role</span>"), "{link}");
    let emoji = format_markdown("<a:dance:222> <:smile:111>");
    assert!(emoji.contains("emojis/222.gif?size=48") && emoji.contains("emojis/111.png?size=48") && emoji.contains(r#"alt=":smile:""#), "{emoji}");
    assert_eq!(format_markdown("<script>"), "&lt;script&gt;");
}

#[test]
fn dollar_signs_stay_literal() {
    // JavaScript's String.replace expanded these in the original ("$$" became "$", "$&" the placeholder).
    let out = format_markdown("`echo $$ $& done` https://x.example/a$$b");
    assert!(out.contains(">echo $$ $&amp; done</code>"), "{out}");
    assert!(out.contains(r#"<a href="https://x.example/a$$b""#), "{out}");
}

#[test]
fn markdown_placeholders_cant_be_forged_by_the_message() {
    // A NUL-delimited "token" in the text must stay text, not pull in the code span's HTML.
    let out = format_markdown("\0TK0\0 `x`");
    assert!(out.starts_with("\u{FFFD}TK0\u{FFFD} <code"), "{out}");
}

#[test]
fn groups_by_author_seven_minutes_and_day() {
    let msg = |id: u64, author: &str, t: &str| json!({ "id": id.to_string(), "timestamp": t, "author": { "id": author, "username": author } });
    let messages = vec![
        msg(1, "a", "2025-06-01T21:50:00+00:00"),
        msg(2, "a", "2025-06-01T21:57:00+00:00"), // exactly 7 minutes: same group
        msg(3, "a", "2025-06-01T21:57:00.001+00:00"),
        msg(4, "b", "2025-06-01T21:58:00+00:00"),
        msg(5, "b", "2025-06-01T22:01:00+00:00"),
    ];
    let sizes = |tz: &FixedOffset| group_messages(&messages, tz).unwrap().iter().map(|g| g.messages.len()).collect::<Vec<_>>();
    assert_eq!(sizes(&FixedOffset::east_opt(0).unwrap()), vec![2, 1, 2]);
    // At UTC+2 midnight falls between 4 and 5, so b's messages split.
    assert_eq!(sizes(&FixedOffset::east_opt(2 * 3600).unwrap()), vec![2, 1, 1, 1]);
    let groups = group_messages(&messages, &Utc).unwrap();
    assert_eq!(groups[0].author.name, "a");
    assert_eq!(groups[0].author.avatar_url, "https://cdn.discordapp.com/embed/avatars/0.png");
}

#[test]
fn bad_timestamps_are_errors() {
    let messages = vec![json!({ "id": "1", "author": { "id": "a" } })];
    match group_messages(&messages, &Utc) {
        Err(ExportError::Fetch(msg)) => assert_eq!(msg, "message 1 has an invalid timestamp: undefined"),
        other => panic!("{:?}", other.map(|g| g.len())),
    }
}

#[test]
fn html_header_fills_every_placeholder() {
    for dark in [true, false] {
        let html = render_html_header("a<b>", "42", dark);
        assert!(!html.contains("${"), "unfilled placeholder");
        assert!(html.contains("<title>Export - a&lt;b&gt;</title>") && html.contains("Channel ID: 42"));
        assert!(html.contains(if dark { "background-color: #36393e;" } else { "background-color: #ffffff;" }));
    }
}

#[test]
fn javascript_number_and_text_quirks() {
    assert_eq!(locale_number(0), "0");
    assert_eq!(locale_number(999), "999");
    assert_eq!(locale_number(1_234_567), "1,234,567");
    // (n / 1024).toFixed(1): ties round up, unlike Rust's formatting.
    let kib = |n: u64| kib_one_decimal(&serde_json::Number::from(n));
    assert_eq!((kib(256), kib(1536), kib(1000), kib(102)), ("0.3".into(), "1.5".into(), "1.0".into(), "0.1".into()));
    assert_eq!(js_slice_utf16("ab😀c", 3), "ab\u{FFFD}");
    assert_eq!(js_slice_utf16("ab😀c", 4), "ab😀");
    assert_eq!(js_string(Some(&json!(2.0))), "2");
    assert_eq!(js_or(&[Some(&json!("")), Some(&json!(0)), None], "x"), "x");
    let t = Utc.with_ymd_and_hms(2026, 3, 5, 19, 4, 9).unwrap();
    assert_eq!((locale_date_time(&t), locale_short_time(&t)), ("3/5/2026, 7:04:09 PM".into(), "07:04 PM".into()));
}

#[test]
fn urls_from_messages_are_limited_to_http() {
    assert_eq!(url_attr("https://x/a?b=1&c=\"2\""), "https://x/a?b=1&amp;c=&quot;2&quot;");
    assert_eq!(url_attr("HTTP://x"), "HTTP://x");
    assert_eq!(url_attr("javascript:alert(1)"), "#");
    assert_eq!(url_attr("undefined"), "#");
}
