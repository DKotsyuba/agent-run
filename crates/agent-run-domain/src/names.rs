//! Agent names: Run's rule over the stack-wide naming crate.
//!
//! The vocabulary and algorithm live in `agent-mcp-names` so every service in
//! the stack derives the same name from the same stable ID. Run's rule is: the
//! shown name is the explicit `display_name` when set, otherwise the generated
//! name of the lineage-root agent ID.

/// Returns the explicit display name when nonblank, else the generated name.
pub use agent_mcp_names::display;
/// Derives the stable generated name of a lineage-root agent ID.
pub use agent_mcp_names::name as agent_name;

/// Formats a display name and profile beside the stable ID for plain-text notices.
pub fn agent_label(name: &str, profile: &str, agent_id: &str) -> String {
    format!(
        "{} ({}) · {agent_id}",
        single_line(name),
        single_line(profile)
    )
}

/// Escapes line breaks, controls and bidi formatting in display metadata.
fn single_line(value: &str) -> String {
    let mut output = String::new();
    for ch in value.chars() {
        if ch.is_control()
            || matches!(ch, '\u{2028}' | '\u{2029}' | '\u{061c}' | '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
        {
            output.extend(ch.escape_unicode());
        } else {
            output.push(ch);
        }
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pins three Bridge fixture inputs and a Run lineage root.
    #[test]
    fn matches_bridge_names() {
        assert_eq!(agent_name("example/claude/default/session"), "Shaded Snow");
        assert_eq!(agent_name("example/codex/default/session"), "Elastic Glade");
        assert_eq!(agent_name("codex/session"), "Zesty Petal");
        assert_eq!(agent_name("ag-20260825-120000-0123456789"), "Delicate Fox");
    }

    /// Keeps notice labels on one line and exposes bidi controls.
    #[test]
    fn labels_escape_invisible_formatting() {
        assert_eq!(
            agent_label("A\nB", "role\u{202e}", "ag-1"),
            r"A\u{a}B (role\u{202e}) · ag-1"
        );
    }

    /// The shown name prefers an explicit label and falls back to the root name.
    #[test]
    fn shown_name_prefers_explicit_label() {
        assert_eq!(display(Some("Named"), "ag-1"), "Named");
        assert_eq!(
            display(None, "ag-20260825-120000-0123456789"),
            "Delicate Fox"
        );
        assert_eq!(
            display(Some("  "), "ag-20260825-120000-0123456789"),
            "Delicate Fox"
        );
    }
}
