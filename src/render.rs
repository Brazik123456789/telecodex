use html_escape::encode_safe;
use pulldown_cmark::{CodeBlockKind, Event, Options, Parser, Tag, TagEnd};
use std::collections::HashMap;
use unicode_segmentation::UnicodeSegmentation;

#[derive(Clone, Debug, PartialEq)]
enum Mark {
    Bold,
    Italic,
    Strike,
    Quote,
    Code,
    Pre(String),
    Link(usize, String),
}
#[derive(Clone)]
struct Span {
    text: String,
    marks: Vec<Mark>,
}
#[derive(Debug)]
pub struct RenderedChunk {
    pub plain: String,
    pub html: String,
}
fn utf16_len(text: &str) -> usize {
    text.encode_utf16().count()
}
fn add(spans: &mut Vec<Span>, text: &str, marks: &[Mark]) {
    if !text.is_empty() {
        spans.push(Span {
            text: text.into(),
            marks: marks.to_vec(),
        });
    }
}
fn boundary(spans: &mut Vec<Span>, count: usize) {
    if let Some(last) = spans.last() {
        let existing = last.text.chars().rev().take_while(|c| *c == '\n').count();
        add(spans, &"\n".repeat(count.saturating_sub(existing)), &[]);
    }
}
fn add_destination(spans: &mut Vec<Span>, url: &str, marks: &[Mark]) {
    add(spans, " (", marks);
    // Code keeps an unsafe/unsupported model URL literal and non-clickable.
    add(spans, url, &[Mark::Code]);
    add(spans, ")", marks);
}
fn safe_url(value: &str) -> bool {
    reqwest::Url::parse(value).is_ok_and(|url| {
        matches!(url.scheme(), "http" | "https" | "tg" | "mailto")
            && url.username().is_empty()
            && url.password().is_none()
            && !value.chars().any(|c| c.is_control() || c.is_whitespace())
    })
}
fn parse(input: &str) -> Vec<Span> {
    let mut spans = Vec::new();
    let mut marks = Vec::new();
    let mut stack: Vec<(Vec<Mark>, Option<String>)> = Vec::new();
    let mut lists: Vec<Option<u64>> = Vec::new();
    let mut link_id = 0;
    let mut code_links = Vec::new();
    for event in Parser::new_ext(input, Options::ENABLE_STRIKETHROUGH) {
        match event {
            Event::Start(tag) => {
                let saved = marks.clone();
                let mut suffix = None;
                match tag {
                    Tag::Paragraph => boundary(&mut spans, if lists.is_empty() { 2 } else { 0 }),
                    Tag::Heading { .. } => {
                        boundary(&mut spans, 2);
                        marks.push(Mark::Bold);
                    }
                    Tag::BlockQuote(_) => {
                        boundary(&mut spans, 2);
                        if !marks.contains(&Mark::Quote) {
                            marks.push(Mark::Quote);
                        }
                    }
                    Tag::Strong => marks.push(Mark::Bold),
                    Tag::Emphasis => marks.push(Mark::Italic),
                    Tag::Strikethrough => marks.push(Mark::Strike),
                    Tag::CodeBlock(kind) => {
                        boundary(&mut spans, 2);
                        let lang = match kind {
                            CodeBlockKind::Fenced(info) => {
                                info.split_whitespace().next().unwrap_or("").to_string()
                            }
                            _ => String::new(),
                        };
                        let lang = if lang.len() <= 40
                            && lang
                                .chars()
                                .all(|c| c.is_ascii_alphanumeric() || "_+-".contains(c))
                        {
                            lang
                        } else {
                            String::new()
                        };
                        marks = vec![Mark::Pre(lang)];
                    }
                    Tag::Link { dest_url, .. } => {
                        if safe_url(&dest_url) {
                            link_id += 1;
                            marks.push(Mark::Link(link_id, dest_url.into_string()));
                        } else {
                            suffix = Some(dest_url.into_string());
                        }
                    }
                    Tag::Image { dest_url, .. } => suffix = Some(dest_url.into_string()),
                    Tag::List(start) => {
                        boundary(&mut spans, 1);
                        lists.push(start);
                    }
                    Tag::Item => {
                        boundary(&mut spans, 1);
                        let indent = "  ".repeat(lists.len().saturating_sub(1));
                        let label = match lists.last_mut() {
                            Some(Some(next)) => {
                                let label = format!("{next}. ");
                                *next += 1;
                                label
                            }
                            _ => "• ".into(),
                        };
                        add(&mut spans, &format!("{indent}{label}"), &marks);
                    }
                    _ => {}
                }
                stack.push((saved, suffix));
            }
            Event::End(tag) => {
                let code_destination = if matches!(tag, TagEnd::Link) {
                    marks.iter().find_map(|mark| match mark {
                        Mark::Link(id, url) if code_links.contains(id) => Some(url.clone()),
                        _ => None,
                    })
                } else {
                    None
                };
                if let Some((saved, suffix)) = stack.pop() {
                    marks = saved;
                    if let Some(destination) = suffix.or(code_destination) {
                        add_destination(&mut spans, &destination, &marks);
                    }
                }
                if matches!(tag, TagEnd::List(_)) {
                    lists.pop();
                }
            }
            Event::Text(text) | Event::Html(text) | Event::InlineHtml(text) => {
                add(&mut spans, &text, &marks)
            }
            Event::Code(text) => {
                for mark in &marks {
                    if let Mark::Link(id, _) = mark {
                        code_links.push(*id);
                    }
                }
                add(&mut spans, &text, &[Mark::Code]);
            }
            Event::SoftBreak | Event::HardBreak => add(&mut spans, "\n", &marks),
            Event::Rule => {
                boundary(&mut spans, 2);
                add(&mut spans, "———", &marks);
            }
            Event::TaskListMarker(done) => add(&mut spans, if done { "☑ " } else { "☐ " }, &marks),
            _ => {}
        }
    }
    if spans.is_empty() {
        add(&mut spans, input, &[]);
    }
    for span in &mut spans {
        span.marks
            .retain(|mark| !matches!(mark, Mark::Link(id, _) if code_links.contains(id)));
    }
    spans
}
fn tags(mark: &Mark) -> (String, &'static str) {
    match mark {
        Mark::Bold => ("<b>".into(), "</b>"),
        Mark::Italic => ("<i>".into(), "</i>"),
        Mark::Strike => ("<s>".into(), "</s>"),
        Mark::Quote => ("<blockquote>".into(), "</blockquote>"),
        Mark::Code => ("<code>".into(), "</code>"),
        Mark::Pre(lang) if !lang.is_empty() => (
            format!("<pre><code class=\"language-{lang}\">"),
            "</code></pre>",
        ),
        Mark::Pre(_) => ("<pre><code>".into(), "</code></pre>"),
        Mark::Link(_, url) => (format!("<a href=\"{}\">", encode_safe(url)), "</a>"),
    }
}
fn append(chunk: &mut RenderedChunk, text: &str, marks: &[Mark]) {
    if text.is_empty() {
        return;
    }
    for mark in marks {
        chunk.html.push_str(&tags(mark).0);
    }
    chunk.html.push_str(&encode_safe(text));
    for mark in marks.iter().rev() {
        chunk.html.push_str(tags(mark).1);
    }
    chunk.plain.push_str(text);
}
fn flush(chunks: &mut Vec<RenderedChunk>, current: &mut RenderedChunk) {
    if !current.plain.is_empty() {
        chunks.push(std::mem::replace(
            current,
            RenderedChunk {
                plain: String::new(),
                html: String::new(),
            },
        ));
    }
}
/// Parse once, then split visible UTF16 text; formatting is balanced in every chunk.
pub fn render_markdown_chunks(input: &str, limit: usize) -> Vec<RenderedChunk> {
    let limit = limit.clamp(2, 4096);
    let spans = parse(input);
    let mut link_lengths: HashMap<usize, usize> = HashMap::new();
    for span in &spans {
        for mark in &span.marks {
            if let Mark::Link(id, _) = mark {
                *link_lengths.entry(*id).or_default() += utf16_len(&span.text);
            }
        }
    }
    let mut last_links = HashMap::new();
    for (index, span) in spans.iter().enumerate() {
        for mark in &span.marks {
            if let Mark::Link(id, _) = mark {
                last_links.insert(*id, index);
            }
        }
    }
    let mut expanded = Vec::new();
    for (index, span) in spans.into_iter().enumerate() {
        let destinations: Vec<_> = span
            .marks
            .iter()
            .filter_map(|mark| match mark {
                Mark::Link(id, url) if link_lengths[id] > limit && last_links[id] == index => {
                    Some(url.clone())
                }
                _ => None,
            })
            .collect();
        expanded.push(span);
        for destination in destinations {
            add_destination(&mut expanded, &destination, &[]);
        }
    }
    let mut chunks = Vec::new();
    let mut current = RenderedChunk {
        plain: String::new(),
        html: String::new(),
    };
    let mut started = Vec::new();
    for span in expanded {
        let marks: Vec<_> = span
            .marks
            .into_iter()
            .filter(|mark| !matches!(mark, Mark::Link(id, _) if link_lengths[id] > limit))
            .collect();
        for mark in &marks {
            if let Mark::Link(id, _) = mark {
                if !started.contains(id) {
                    if utf16_len(&current.plain) + link_lengths[id] > limit {
                        flush(&mut chunks, &mut current);
                    }
                    started.push(*id);
                }
            }
        }
        let mut part = String::new();
        let mut size = utf16_len(&current.plain);
        for grapheme in span.text.graphemes(true) {
            // An oversized combining sequence must fall back to codepoints without loss.
            let units: Vec<&str> = if utf16_len(grapheme) > limit {
                grapheme
                    .char_indices()
                    .map(|(i, c)| &grapheme[i..i + c.len_utf8()])
                    .collect()
            } else {
                vec![grapheme]
            };
            for unit in units {
                let length = utf16_len(unit);
                if size + length > limit {
                    append(&mut current, &part, &marks);
                    part.clear();
                    flush(&mut chunks, &mut current);
                    size = 0;
                }
                part.push_str(unit);
                size += length;
            }
        }
        append(&mut current, &part, &marks);
    }
    flush(&mut chunks, &mut current);
    chunks
}
pub fn render_markdown_to_html(input: &str) -> String {
    let spans = parse(input);
    let mut rendered = RenderedChunk {
        plain: String::new(),
        html: String::new(),
    };
    for span in spans {
        append(&mut rendered, &span.text, &span.marks);
    }
    if rendered.html.is_empty() {
        " ".into()
    } else {
        rendered.html
    }
}
/// Literal-text users (questions/status) keep their source content, measured in UTF16.
pub fn split_text(input: &str, max_chars: usize) -> Vec<String> {
    let mut chunks = Vec::new();
    let mut current = String::new();
    let limit = max_chars.max(2);
    let mut size = 0;
    for point in input.chars() {
        if size + point.len_utf16() > limit {
            chunks.push(std::mem::take(&mut current));
            size = 0;
        }
        current.push(point);
        size += point.len_utf16();
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    chunks
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn renders_code_blocks() {
        assert!(
            render_markdown_to_html("hello\n```rs\nfn main() {}\n```")
                .contains("<pre><code class=\"language-rs\">")
        );
    }
    #[test]
    fn leaves_local_markdown_links_as_text() {
        assert_eq!(
            render_markdown_to_html("[repo](/home/s/projects/repo)"),
            "repo (<code>&#x2F;home&#x2F;s&#x2F;projects&#x2F;repo</code>)"
        );
    }
    #[test]
    fn renders_http_markdown_links_as_anchors() {
        assert_eq!(
            render_markdown_to_html("[site](https://example.com)"),
            "<a href=\"https:&#x2F;&#x2F;example.com\">site</a>"
        );
    }
    #[test]
    fn does_not_render_markdown_inside_inline_code() {
        assert_eq!(
            render_markdown_to_html("`services/internal/project-catalog/**`"),
            "<code>services&#x2F;internal&#x2F;project-catalog&#x2F;**</code>"
        );
    }
    #[test]
    fn splits_large_text() {
        assert_eq!(split_text(&"a".repeat(20), 7).len(), 3);
    }
    #[test]
    fn normal_markdown_and_untrusted_html() {
        let html = render_markdown_to_html(
            "# Title\n\n**bold** and *italic*\n\n> 引用\n\n- один\n- two\n\n<script>x</script>",
        );
        for part in [
            "<b>Title</b>",
            "<b>bold</b>",
            "<i>italic</i>",
            "<blockquote>引用</blockquote>",
            "• один",
            "&lt;script&gt;",
        ] {
            assert!(html.contains(part), "{html}");
        }
        assert!(!render_markdown_to_html("[bad](javascript:alert(1))").contains("<a"));
        assert_eq!(render_markdown_to_html("**"), "**");
        assert_eq!(render_markdown_to_html("**prefix"), "**prefix");
    }
    #[test]
    fn long_code_balances_chunks_and_preserves_every_character() {
        let code = "👩‍💻 **literal** <&> 中文\n".repeat(1000);
        let chunks = render_markdown_chunks(&format!("```rust\n{code}```"), 4096);
        assert_eq!(
            chunks.iter().map(|c| c.plain.as_str()).collect::<String>(),
            code
        );
        for chunk in chunks {
            assert!(utf16_len(&chunk.plain) <= 4096);
            assert!(
                chunk
                    .html
                    .starts_with("<pre><code class=\"language-rust\">")
            );
            assert!(chunk.html.ends_with("</code></pre>"));
        }
    }
    #[test]
    fn links_move_whole_and_oversized_labels_degrade_to_text() {
        let chunks = render_markdown_chunks(
            &format!("{} [**link**](https://example.test)", "x".repeat(4093)),
            4096,
        );
        assert_eq!(chunks.len(), 2);
        assert!(!chunks[0].html.contains("<a"));
        assert!(chunks[1].html.contains("<a"));
        let label = "😀".repeat(3000);
        let chunks = render_markdown_chunks(&format!("[{label}](https://example.test)"), 4096);
        assert_eq!(
            chunks.iter().map(|c| c.plain.as_str()).collect::<String>(),
            format!("{label} (https://example.test)")
        );
        assert!(
            chunks
                .iter()
                .all(|c| !c.html.contains("<a") && utf16_len(&c.plain) <= 4096)
        );
    }
    #[test]
    fn link_code_and_unsafe_destinations_are_preserved_without_active_links() {
        let rendered =
            render_markdown_to_html("[hello `**literal**` world](https://example.test/?a=1&b=2)");
        assert!(!rendered.contains("<a"));
        assert!(rendered.contains("<code>**literal**</code>"));
        assert!(rendered.contains("<code>https:&#x2F;&#x2F;example.test&#x2F;?a=1&amp;b=2</code>"));
        let unsafe_link = render_markdown_to_html("[bad](javascript:alert(1))");
        assert!(!unsafe_link.contains("<a"));
        assert!(unsafe_link.contains("<code>javascript:alert(1)</code>"));
    }
}
