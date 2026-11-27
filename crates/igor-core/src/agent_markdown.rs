use pulldown_cmark::{CodeBlockKind, Event, Options, Parser, Tag, TagEnd};
use thiserror::Error;

use crate::CapturedAgentReport;

/// Publication limit, independent of the larger transport capture limit.
pub const MAX_AGENT_MARKDOWN_BYTES: u64 = 1024 * 1024;

#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum AgentMarkdownError {
    #[error("agent Markdown exceeds its publication size limit")]
    TooLarge,
    #[error("agent Markdown has no report prose")]
    NoProse,
    #[error("agent Markdown contains a disallowed control character")]
    ControlCharacter,
    #[error("agent Markdown contains a reserved ownership marker")]
    OwnershipMarker,
    #[error("agent Markdown contains raw HTML")]
    RawHtml,
    #[error("agent Markdown contains an image")]
    Image,
    #[error("agent Markdown contains a link other than a fragment or credential-free HTTPS URL")]
    Link,
    #[error("agent Markdown contains an unclosed or unsupported nested code fence")]
    CodeFence,
}

/// A capture accepted under the report Markdown policy. This does not authorize
/// a destination or attest to scientific accuracy or experimental provenance.
#[derive(Debug)]
pub struct ValidatedAgentReport(CapturedAgentReport);

impl ValidatedAgentReport {
    #[must_use]
    pub fn capture(&self) -> &CapturedAgentReport {
        &self.0
    }
}

/// Validates a CommonMark document with GFM tables, strikethrough and task lists.
/// Returns the same bytes on success; no rewriting, rendering or file I/O.
pub fn validate_agent_markdown(
    capture: CapturedAgentReport,
) -> Result<ValidatedAgentReport, AgentMarkdownError> {
    validate(capture.markdown())?;
    Ok(ValidatedAgentReport(capture))
}

fn forbidden_character(c: char) -> bool {
    (c.is_control() && !matches!(c, '\t' | '\n' | '\r'))
        || matches!(c, '\u{061c}' | '\u{200e}'..='\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}' | '\u{feff}')
}

pub(crate) fn validate(body: &str) -> Result<(), AgentMarkdownError> {
    use AgentMarkdownError as Error;
    if body.len() as u64 > MAX_AGENT_MARKDOWN_BYTES {
        return Err(Error::TooLarge);
    }
    if body.chars().any(forbidden_character) {
        return Err(Error::ControlCharacter);
    }
    if body.contains("igor:generated-file:") {
        return Err(Error::OwnershipMarker);
    }

    let options =
        Options::ENABLE_TABLES | Options::ENABLE_STRIKETHROUGH | Options::ENABLE_TASKLISTS;
    let mut paragraph = false;
    let mut prose = false;
    let mut depth = 0;
    for (event, span) in Parser::new_ext(body, options).into_offset_iter() {
        let starts = matches!(event, Event::Start(_));
        if matches!(event, Event::End(_)) {
            depth -= 1;
        }
        match event {
            Event::Html(_) | Event::InlineHtml(_) => return Err(Error::RawHtml),
            Event::Start(Tag::Image { .. }) => return Err(Error::Image),
            Event::Start(Tag::Link { dest_url, .. }) if !safe_link(&dest_url) => {
                return Err(Error::Link);
            }
            Event::Start(Tag::CodeBlock(CodeBlockKind::Fenced(_)))
                if depth != 0 || !closed_fence(&body[span]) =>
            {
                return Err(Error::CodeFence);
            }
            Event::Start(Tag::Paragraph) => paragraph = true,
            Event::End(TagEnd::Paragraph) => paragraph = false,
            Event::Text(text) => {
                if text.chars().any(forbidden_character) {
                    return Err(Error::ControlCharacter);
                }
                prose |= paragraph && text.chars().any(char::is_alphanumeric);
            }
            Event::Code(text) if text.chars().any(forbidden_character) => {
                return Err(Error::ControlCharacter);
            }
            _ => {}
        }
        if starts {
            depth += 1;
        }
    }
    if !prose {
        return Err(Error::NoProse);
    }
    Ok(())
}

fn safe_link(dest: &str) -> bool {
    if dest
        .chars()
        .any(|c| forbidden_character(c) || c.is_whitespace() || c == '\\')
    {
        return false;
    }
    dest.strip_prefix('#')
        .is_some_and(|fragment| !fragment.is_empty())
        || (dest.starts_with("https://")
            && url::Url::parse(dest).is_ok_and(|url| {
                url.host_str().is_some() && url.username().is_empty() && url.password().is_none()
            }))
}

// The parser accepts EOF as an implicit close; require an explicit top-level
// closing fence in the original byte span.
fn closed_fence(span: &str) -> bool {
    let mut lines = span.lines();
    let Some(open) = lines.next().map(|line| line.trim_start_matches(' ')) else {
        return false;
    };
    let Some(marker @ (b'`' | b'~')) = open.bytes().next() else {
        return false;
    };
    let width = open.bytes().take_while(|&byte| byte == marker).count();
    let Some(close) = lines.last() else {
        return false;
    };
    let trimmed = close.trim_start_matches(' ');
    if close.len() - trimmed.len() > 3 {
        return false;
    }
    let close = trimmed;
    let closing_width = close.bytes().take_while(|&byte| byte == marker).count();
    width >= 3
        && closing_width >= width
        && close[closing_width..].trim_matches([' ', '\t']).is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_report_prose_gfm_tables_links_and_closed_fences() {
        let report = "# Résumé\r\n\r\nAccuracy was **0.82**. [Source][ref] [Results](#results)\r\n\r\n| Seed | Accuracy |\r\n| --- | --- |\r\n| 1 | 0.82 |\r\n\r\n~~~json\r\n{\"value\": 0.82}\r\n~~~~\r\n\r\n[ref]: https://example.org/paper\r\n";
        assert_eq!(validate(report), Ok(()));
        assert_eq!(
            validate("# Report\n\nEscaped \u{003c} notation: `x < y`.\n\n```\n```"),
            Ok(())
        );
    }

    #[test]
    fn rejects_empty_oversized_or_unfinished_manuscripts() {
        use AgentMarkdownError as E;
        for body in [
            "",
            " \t\n",
            "# Title\n",
            "```md\n# Title\n\nFull response wrapped in a fence.\n```\n",
            "`code only`",
        ] {
            assert_eq!(validate(body), Err(E::NoProse), "{body:?}");
        }
        for body in [
            "Paragraph.\n\n```rust\nfn main() {}",
            "Paragraph.\n\n````\n```\n",
            "Paragraph.\n\n```\n    ```\n",
            "Paragraph.\n\n```\n\t```\n",
        ] {
            assert_eq!(validate(body), Err(E::CodeFence), "{body:?}");
        }
        let limit = MAX_AGENT_MARKDOWN_BYTES as usize;
        assert_eq!(validate(&"é".repeat(limit / 2)), Ok(()));
        assert_eq!(validate(&"é".repeat(limit / 2 + 1)), Err(E::TooLarge));
    }

    #[test]
    fn rejects_active_markup_and_disallowed_destinations_without_echoing_payloads() {
        use AgentMarkdownError as E;
        for (tail, expected) in [
            ("<!-- igor:generated-file:v1 -->", E::OwnershipMarker),
            ("`igor:generated-file:v1`", E::OwnershipMarker),
            ("<script>alert(1)</script>", E::RawHtml),
            ("A <img src=x> sentence", E::RawHtml),
            ("![chart](https://example.org/img)", E::Image),
            ("[remote](/etc/passwd)", E::Link),
            ("[remote](//example.org/path)", E::Link),
            ("[remote](file:///private)", E::Link),
            ("[remote](jav&#x61;script:alert%281%29)", E::Link),
            ("[remote][target]\n\n[target]: data:text/html,boom", E::Link),
            ("<http://example.org/>", E::Link),
            ("[remote](https://user:password@example.org)", E::Link),
            ("nul\0byte", E::ControlCharacter),
            ("direction \u{202e} reversal", E::ControlCharacter),
            ("direction &#x202e; reversal", E::ControlCharacter),
        ] {
            assert_eq!(
                validate(&format!("Report prose.\n\n{tail}")),
                Err(expected),
                "{tail:?}"
            );
        }
        assert!(!E::Link.to_string().contains("password"));
    }
}
