//! Shared terminal presentation for every Kalam CLI command.
//!
//! Business logic should pass plain text here. Color, glyphs, and layout stay
//! in this module so human output can change without touching command flow.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Glyphs {
    pub unicode: bool,
    pub brand: &'static str,
    pub prompt: &'static str,
    pub spinner: &'static str,
    pub success: &'static str,
    pub failure: &'static str,
    pub pending: &'static str,
    pub running: &'static str,
    pub warning: &'static str,
    pub detail: &'static str,
    pub skipped: &'static str,
    pub added: &'static str,
    pub modified: &'static str,
    pub removed: &'static str,
    pub selected: &'static str,
}

impl Glyphs {
    pub const UNICODE: Self = Self {
        unicode: true,
        brand: "◆",
        prompt: "❯",
        spinner: "⠋",
        success: "✓",
        failure: "✗",
        pending: "○",
        running: "●",
        warning: "!",
        detail: "↳",
        skipped: "–",
        added: "+",
        modified: "~",
        removed: "−",
        selected: "◉",
    };

    pub const ASCII: Self = Self {
        unicode: false,
        brand: "*",
        prompt: ">",
        spinner: "*",
        success: "+",
        failure: "x",
        pending: "o",
        running: "*",
        warning: "!",
        detail: ">",
        skipped: "-",
        added: "+",
        modified: "~",
        removed: "-",
        selected: "(*)",
    };

    /// Unicode by default. `KALAM_ASCII=1` or `TERM=dumb` selects ASCII glyphs.
    /// Color is independent of this choice.
    pub fn detect() -> Self {
        if ascii_requested() {
            Self::ASCII
        } else {
            Self::UNICODE
        }
    }
}

fn ascii_requested() -> bool {
    match std::env::var("KALAM_ASCII") {
        Ok(value) => !matches!(value.as_str(), "0" | "false" | "FALSE" | "no" | "NO"),
        Err(_) => std::env::var("TERM").ok().as_deref() == Some("dumb"),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tone {
    Plain,
    Brand,
    Prompt,
    Success,
    Failure,
    Warning,
    Muted,
    Accent,
    Info,
}

pub fn paint(value: &str, color: bool, tone: Tone) -> String {
    if !color || tone == Tone::Plain {
        return value.to_string();
    }
    let (bold, code) = match tone {
        Tone::Plain => return value.to_string(),
        Tone::Brand | Tone::Prompt | Tone::Accent => (true, "36"),
        Tone::Success => (false, "32"),
        Tone::Failure => (true, "31"),
        Tone::Warning => (true, "33"),
        Tone::Muted => (false, "90"),
        Tone::Info => (false, "34"),
    };
    if bold {
        format!("\u{1b}[1;{code}m{value}\u{1b}[0m")
    } else {
        format!("\u{1b}[{code}m{value}\u{1b}[0m")
    }
}

pub fn human_presentation(agent: bool, json: bool) -> bool {
    !agent && !json
}

pub fn normalize_command_title(title: &str) -> String {
    let trimmed = title.trim();
    let stripped = trimmed
        .strip_prefix("KalamDB ")
        .or_else(|| trimmed.strip_prefix("kalam "))
        .unwrap_or(trimmed);
    stripped.trim().to_string()
}

pub fn command_header_lines(
    command: &str,
    subtitle: Option<&str>,
    color: bool,
    glyphs: Glyphs,
) -> Vec<String> {
    let title = format!("{} kalam {}", glyphs.brand, command.trim());
    let mut lines = vec![paint(&title, color, Tone::Brand)];
    if let Some(subtitle) = subtitle.map(str::trim).filter(|line| !line.is_empty()) {
        lines.push(format!("  {}", paint(subtitle, color, Tone::Muted)));
    }
    lines
}

/// Aligned key-value rows. Width is counted in characters, not bytes.
pub fn kv_lines(fields: &[(&str, &str)], color: bool) -> Vec<String> {
    let width = fields.iter().map(|(label, _)| label.chars().count()).max().unwrap_or(0).max(8);
    fields
        .iter()
        .map(|(label, value)| {
            let padded = format!("{label:<width$}");
            format!(
                "  {}  {}",
                paint(&padded, color, Tone::Muted),
                paint(value, color, Tone::Accent)
            )
        })
        .collect()
}

pub fn normalize_prompt_label(label: &str) -> String {
    let trimmed = label.trim().trim_end_matches(':').trim();
    format!("{trimmed}:")
}

pub fn prompt_text(label: &str, color: bool, glyphs: Glyphs) -> String {
    let text = format!("{} {} ", glyphs.prompt, normalize_prompt_label(label));
    paint(&text, color, Tone::Prompt)
}

pub fn status_line(glyph: &str, message: &str, color: bool, tone: Tone) -> String {
    paint(&format!("{glyph} {message}"), color, tone)
}

pub fn error_lines<D: AsRef<str>, H: AsRef<str>>(
    summary: &str,
    details: &[D],
    hints: &[H],
    color: bool,
    glyphs: Glyphs,
) -> Vec<String> {
    let mut lines = vec![status_line(glyphs.failure, summary, color, Tone::Failure)];
    if !details.is_empty() {
        lines.push(String::new());
        for detail in details {
            lines.push(format!("  {}", detail.as_ref()));
        }
    }
    if !hints.is_empty() {
        lines.push(String::new());
        for hint in hints {
            lines.push(format!("  {}", hint.as_ref()));
        }
    }
    lines
}

pub fn sign_in_lines<H: AsRef<str>>(
    server_url: &str,
    source: Option<&str>,
    hints: &[H],
    color: bool,
    glyphs: Glyphs,
) -> Vec<String> {
    let mut fields = vec![("Server", server_url)];
    if let Some(source) = source {
        fields.push(("Source", source));
    }
    let mut lines = command_header_lines("sign in", None, color, glyphs);
    lines.push(String::new());
    lines.extend(kv_lines(&fields, color));
    if !hints.is_empty() {
        lines.push(String::new());
        for hint in hints {
            let text = format!("  {} {}", glyphs.detail, hint.as_ref());
            lines.push(paint(&text, color, Tone::Muted));
        }
    }
    lines.push(String::new());
    lines.push(paint("  Ctrl+C to cancel", color, Tone::Muted));
    lines
}

pub fn sign_in_label(label: &str) -> &str {
    match label.trim().trim_end_matches(':').trim() {
        "user" | "username" => "Username",
        "password" => "Password",
        other => other,
    }
}

/// Real elapsed time for a progress task. Sub-100ms work stays unmarked.
pub fn elapsed_suffix(duration: std::time::Duration) -> String {
    let millis = duration.as_millis();
    if millis < 100 {
        String::new()
    } else if millis < 10_000 {
        format!("  {:.1}s", millis as f64 / 1000.0)
    } else {
        format!("  {}s", duration.as_secs())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unicode_and_ascii_headers_share_the_same_layout() {
        let unicode = command_header_lines("dev", Some("v0.9.0"), false, Glyphs::UNICODE);
        let ascii = command_header_lines("dev", Some("v0.9.0"), false, Glyphs::ASCII);
        assert_eq!(unicode, vec!["◆ kalam dev".to_string(), "  v0.9.0".to_string()]);
        assert_eq!(ascii, vec!["* kalam dev".to_string(), "  v0.9.0".to_string()]);
    }

    #[test]
    fn color_is_independent_of_glyphs() {
        let colored = command_header_lines("dev", None, true, Glyphs::ASCII);
        let plain = command_header_lines("dev", None, false, Glyphs::UNICODE);
        assert!(colored[0].contains("* kalam dev"));
        assert!(colored[0].contains('\u{1b}'));
        assert_eq!(plain, vec!["◆ kalam dev".to_string()]);
        assert!(!plain[0].contains('\u{1b}'));
    }

    #[test]
    fn key_values_align_by_characters_not_bytes() {
        let lines = kv_lines(&[("Café", "ready"), ("Server", "http://localhost")], false);
        let column = |line: &str, value: &str| {
            let byte = line.find(value).expect("value");
            line[..byte].chars().count()
        };
        assert_eq!(column(&lines[0], "ready"), column(&lines[1], "http://"));
        assert!(lines[0].contains("Café"));
    }

    #[test]
    fn prompts_keep_a_visible_field_and_trailing_space() {
        let prompt = prompt_text("Username", false, Glyphs::UNICODE);
        assert_eq!(prompt, "❯ Username: ");
        let ascii = prompt_text("Password", false, Glyphs::ASCII);
        assert_eq!(ascii, "> Password: ");
        assert!(prompt.ends_with(' '));
        assert!(prompt.contains(':'));
    }

    #[test]
    fn sign_in_screen_states_the_server_and_cancel_hint() {
        let lines = sign_in_lines(
            "http://localhost:2900",
            Some("local default"),
            &["root password is in .kalam/server.toml or KALAMDB_ROOT_PASSWORD"],
            false,
            Glyphs::UNICODE,
        );
        let text = lines.join("\n");
        assert!(text.starts_with("◆ kalam sign in"));
        assert!(text.contains("Server"));
        assert!(text.contains("http://localhost:2900"));
        assert!(text.contains("Source"));
        assert!(text.contains("local default"));
        assert!(text.contains("↳ root password"));
        assert!(text.contains("Ctrl+C to cancel"));
    }

    #[test]
    fn errors_include_context_and_a_next_step_without_color() {
        let lines = error_lines(
            "Database connection failed",
            &[
                "Target  http://localhost:2900",
                "Reason  Connection refused",
            ],
            &["Start the local database with: kalam up"],
            false,
            Glyphs::ASCII,
        );
        assert_eq!(
            lines,
            vec![
                "x Database connection failed".to_string(),
                String::new(),
                "  Target  http://localhost:2900".to_string(),
                "  Reason  Connection refused".to_string(),
                String::new(),
                "  Start the local database with: kalam up".to_string(),
            ]
        );
    }

    #[test]
    fn elapsed_suffix_omits_instant_work() {
        assert_eq!(elapsed_suffix(std::time::Duration::from_millis(40)), "");
        assert_eq!(elapsed_suffix(std::time::Duration::from_millis(1500)), "  1.5s");
        assert_eq!(elapsed_suffix(std::time::Duration::from_secs(12)), "  12s");
    }

    #[test]
    fn narrow_titles_drop_repeated_branding() {
        assert_eq!(normalize_command_title("KalamDB server setup"), "server setup");
        assert_eq!(normalize_command_title("kalam sign in"), "sign in");
    }

    #[test]
    fn agent_and_json_skip_human_chrome() {
        assert!(!human_presentation(true, false));
        assert!(!human_presentation(false, true));
        assert!(human_presentation(false, false));
    }
}
