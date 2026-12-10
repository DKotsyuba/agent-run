//! Claude Code background tasks as an idle-health wait source.
//!
//! A background `Bash` result names a task id; the CLI later emits one owned
//! `task-notification` carrying the same id. Only those two closed shapes are
//! read, and only the id and a closed status leave this module: command text,
//! output paths and summaries are never retained.

use serde_json::Value;

/// Longest task id accepted; real ids are short alphanumeric tokens.
const MAX_ID: usize = 64;

/// A bounded id token of ASCII letters, digits, `_` and `-`.
fn token(text: &str) -> Option<String> {
    let id: String = text
        .chars()
        .take_while(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-'))
        .collect();
    (1..=MAX_ID).contains(&id.len()).then_some(id)
}

/// The task id of a tool result that moved a command to the background, from
/// the structured result when present, otherwise from the CLI's fixed wording
/// ("... in background with ID: <id>" / "... moved to the background (ID: <id>)").
pub(crate) fn started(frame: &Value, text: &str) -> Option<String> {
    for key in ["tool_use_result", "toolUseResult"] {
        if let Some(id) = frame[key]["backgroundTaskId"].as_str().and_then(token) {
            return Some(id);
        }
    }
    let lower = text.to_ascii_lowercase();
    let background = lower.find("background")?;
    let rest = &text[background..];
    let id = rest.find("ID: ")?;
    token(&rest[id + 4..])
}

/// Task id and status of one owned task-notification frame. Text-only content
/// is read; the closed `<task-id>` and `<status>` tags carry both facts.
pub(crate) fn finished(frame: &Value) -> Option<(String, String)> {
    if frame.pointer("/origin/kind").and_then(Value::as_str) != Some("task-notification") {
        return None;
    }
    let content = frame.pointer("/message/content")?;
    let text = match content {
        Value::String(text) => text.clone(),
        Value::Array(blocks) => blocks
            .iter()
            .filter_map(|block| block.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("\n"),
        _ => return None,
    };
    let tag = |name: &str| {
        let open = format!("<{name}>");
        let start = text.find(&open)? + open.len();
        let end = text[start..].find(&format!("</{name}>"))? + start;
        Some(text[start..end].trim().to_owned())
    };
    let id = token(&tag("task-id")?)?;
    let status = tag("status").unwrap_or_else(|| "completed".into());
    // Only a closed set of terminal words is retained.
    let status = match status.as_str() {
        "failed" | "killed" | "stopped" | "cancelled" | "error" => status,
        "running" | "started" | "in_progress" | "pending" => return None,
        _ => "completed".into(),
    };
    Some((id, status))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// Both fixed result wordings and the structured field yield the task id.
    #[test]
    fn background_results_name_their_task() {
        assert_eq!(
            started(&json!({}), "Command running in background with ID: bz3k9x. Output is being written to: /t/bz3k9x.output").as_deref(),
            Some("bz3k9x")
        );
        assert_eq!(
            started(&json!({}), "Command did not complete within its 120s timeout and was moved to the background (ID: b1sgdp8s0). Output is being written to: /x").as_deref(),
            Some("b1sgdp8s0")
        );
        assert_eq!(
            started(
                &json!({"tool_use_result":{"backgroundTaskId":"abc_1"}}),
                "ok"
            )
            .as_deref(),
            Some("abc_1")
        );
        for plain in ["done", "ID: nothing", "run in background: yes", ""] {
            assert_eq!(started(&json!({}), plain), None, "{plain}");
        }
    }

    /// A completed notification closes its task; running ones and foreign shapes do not.
    #[test]
    fn notification_closes_its_task() {
        let frame = |content: Value| {
            json!({"type":"user","origin":{"kind":"task-notification","producer":"session-task"},
                "message":{"role":"user","content":content}})
        };
        let text = "<task-notification>\n<task-id>b1sgdp8s0</task-id>\n<status>completed</status>\n<summary>Background command \"x\" completed (exit code 0)</summary>\n</task-notification>";
        assert_eq!(
            finished(&frame(json!(text))),
            Some(("b1sgdp8s0".into(), "completed".into()))
        );
        assert_eq!(
            finished(&frame(
                json!([{"type":"text","text":text.replace("completed</status>","killed</status>")}])
            )),
            Some(("b1sgdp8s0".into(), "killed".into()))
        );
        assert_eq!(
            finished(&frame(json!(
                text.replace("completed</status>", "running</status>")
            ))),
            None
        );
        assert_eq!(
            finished(&frame(json!("<task-notification></task-notification>"))),
            None
        );
        assert_eq!(
            finished(&json!({"type":"user","message":{"role":"user","content":text}})),
            None
        );
    }
}
