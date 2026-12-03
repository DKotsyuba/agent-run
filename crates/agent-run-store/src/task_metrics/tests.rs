use super::*;
use serde_json::json;

/// Builds journal rows; `seq` follows the slice order.
struct Journal {
    rows: Vec<JournalRow>,
    attempt: String,
}

impl Journal {
    fn new() -> Self {
        Self {
            rows: Vec::new(),
            attempt: "att_1".into(),
        }
    }

    fn push(
        &mut self,
        at: f64,
        role: &str,
        name: &str,
        content: &str,
        id: &str,
        turn: Option<&str>,
    ) {
        self.rows.push(JournalRow {
            seq: self.rows.len() as i64 + 1,
            attempt: Some(self.attempt.clone()),
            at,
            role: role.into(),
            name: (!name.is_empty()).then(|| name.into()),
            content: Some(content.into()),
            raw_ref: (!id.is_empty()).then(|| id.into()),
            error: None,
            content_complete: Some(true),
            turn_ref: turn.map(str::to_owned),
            parent_ref: None,
        });
    }

    fn call(
        &mut self,
        at: f64,
        name: &str,
        input: serde_json::Value,
        id: &str,
        turn: Option<&str>,
    ) {
        self.push(at, "tool_call", name, &input.to_string(), id, turn);
    }

    fn raw_call(&mut self, at: f64, name: &str, input: &str, id: &str) {
        self.push(at, "tool_call", name, input, id, None);
    }

    fn result(&mut self, at: f64, name: &str, id: &str, bytes: usize, error: Option<bool>) {
        self.push(at, "tool_result", name, &"x".repeat(bytes), id, None);
        self.rows.last_mut().unwrap().error = error;
    }
}

fn inputs(harness: Harness, turn_refs: bool) -> Inputs {
    Inputs {
        harness,
        workdir: "/work/repo".into(),
        tmpdir: Some("/work/repo/.scratch".into()),
        started_at: Some(100.0),
        finished_at: 200.0,
        turn_refs,
    }
}

#[test]
fn claude_reads_edits_tests_and_turns() {
    let mut j = Journal::new();
    // Claude journals a call twice: empty at content_block_start, then full.
    j.call(101.0, "Read", json!(""), "t1", Some("m1"));
    j.rows.last_mut().unwrap().content = Some(String::new());
    j.call(
        101.5,
        "Read",
        json!({"file_path":"src/a.rs"}),
        "t1",
        Some("m1"),
    );
    j.call(
        101.6,
        "Read",
        json!({"file_path":"src/b.rs","offset":10,"limit":50}),
        "t2",
        Some("m1"),
    );
    j.result(103.0, "Read", "t1", 25_000, None);
    j.result(103.0, "Read", "t2", 100, None);
    j.call(
        104.0,
        "Read",
        json!({"file_path":"/work/repo/src/a.rs","offset":100}),
        "t3",
        Some("m2"),
    );
    j.result(105.0, "Read", "t3", 100, None);
    j.call(
        106.0,
        "Bash",
        json!({"command":"cd src && sed -n '1,20p' a.rs"}),
        "t4",
        Some("m3"),
    );
    j.result(107.0, "Bash", "t4", 10, Some(false));
    j.call(
        108.0,
        "Edit",
        json!({"file_path":"src/a.rs","old_string":"a","new_string":"b"}),
        "t5",
        Some("m4"),
    );
    j.result(109.0, "Edit", "t5", 10, Some(true));
    j.call(
        110.0,
        "Read",
        json!({"file_path":"src/a.rs"}),
        "t6",
        Some("m5"),
    );
    j.result(111.0, "Read", "t6", 10, None);
    j.call(
        112.0,
        "Bash",
        json!({"command":"cargo test -p x 2>&1 | tail -5"}),
        "t7",
        Some("m6"),
    );
    j.result(130.0, "Bash", "t7", 10, Some(false));
    j.call(
        131.0,
        "Bash",
        json!({"command":"cargo test -p x 2>&1 | tail -5"}),
        "t8",
        Some("m7"),
    );
    j.result(140.0, "Bash", "t8", 10, Some(false));
    j.call(
        141.0,
        "Bash",
        json!({"command":"cat .scratch/t.log"}),
        "t9",
        Some("m8"),
    );
    j.result(142.0, "Bash", "t9", 10, None);
    j.call(
        143.0,
        "mcp__agent_run_worker__finish",
        json!({"status":"done"}),
        "t10",
        Some("m9"),
    );
    j.result(144.0, "mcp__agent_run_worker__finish", "t10", 10, None);
    j.push(145.0, "assistant", "", "done", "m9", Some("m9"));
    let measured = measure(&inputs(Harness::ClaudeCode, true), &j.rows);
    let work = &measured.work;
    assert_eq!(work.tool_calls, Some(9));
    assert_eq!(work.failed_tool_calls, Some(1));
    assert_eq!(work.turns_with_tools, Some(8));
    assert_eq!(work.batched_turns, Some(1));
    // m2 (Read) after m1 (two calls) does not count; m2 -> m3 (shell read) does.
    assert_eq!(work.seq_single_reads, Some(1));
    // a.rs, b.rs, a.rs (offset), a.rs (shell sed), a.rs after edit.
    assert_eq!(work.reads, Some(5));
    assert_eq!(work.ranged_reads, Some(3));
    assert_eq!(work.short_ranged_reads, Some(2));
    assert_eq!(work.median_range_lines, Some(50.0));
    assert_eq!(work.rereads, Some(2));
    assert_eq!(work.max_same_file_reads, Some(4));
    assert_eq!(work.edits, Some(1));
    assert_eq!(work.shell_calls, Some(4));
    assert_eq!(work.shell_reads, Some(1));
    assert_eq!(work.shell_log_reads, Some(1));
    assert_eq!(work.shell_searches, Some(0));
    assert_eq!(work.shell_edits, Some(0));
    assert_eq!(work.test_runs, Some(2));
    assert_eq!(work.test_reruns_without_edit, Some(1));
    assert_eq!(work.huge_outputs, Some(1));
    assert_eq!(measured.first_edit_at, Some(108.0));
    // m1..m9 distinct turn refs over assistant and tool-call rows.
    assert_eq!(measured.model_calls, Some(9));
    // Tool union: [101.5,103] (t1's input completes at 101.5) + 1 + 1 + 1 + 1
    // + 18 + 9 + 1; the worker tool is excluded.
    let tool = measured.tool_ms.unwrap();
    assert!((tool - 33_500.0).abs() < 1e-6, "{tool}");
}

#[test]
fn turn_metrics_are_null_without_turn_refs_and_subagents_are_excluded() {
    let mut j = Journal::new();
    j.call(101.0, "Task", json!({"prompt":"x"}), "parent", None);
    j.call(102.0, "Read", json!({"file_path":"/x"}), "inner", None);
    j.rows.last_mut().unwrap().parent_ref = Some("parent".into());
    j.result(150.0, "Task", "parent", 10, None);
    let measured = measure(&inputs(Harness::ClaudeCode, false), &j.rows);
    assert_eq!(measured.work.tool_calls, Some(1));
    assert_eq!(measured.work.reads, Some(0));
    assert_eq!(measured.work.turns_with_tools, None);
    assert_eq!(measured.work.batched_turns, None);
    assert_eq!(measured.work.seq_single_reads, None);
    assert_eq!(measured.model_calls, None);
}

#[test]
fn unresulted_calls_end_at_the_next_row_or_finish() {
    let mut j = Journal::new();
    j.call(110.0, "Bash", json!({"command":"sleep 5"}), "a", None);
    j.push(115.0, "assistant", "", "next", "", None);
    j.call(190.0, "Bash", json!({"command":"sleep 100"}), "b", None);
    let measured = measure(&inputs(Harness::ClaudeCode, false), &j.rows);
    assert_eq!(measured.work.polls, Some(2));
    let tool = measured.tool_ms.unwrap();
    assert!((tool - 15_000.0).abs() < 1e-6, "{tool}");
    let mut never_started = inputs(Harness::ClaudeCode, false);
    never_started.started_at = None;
    assert_eq!(measure(&never_started, &j.rows).tool_ms, None);
}

#[test]
fn codex_command_strings_and_file_changes() {
    let mut j = Journal::new();
    j.raw_call(
        101.0,
        "command",
        "/bin/bash -lc 'nl -ba src/lib.rs | sed -n '\"'\"'120,260p'\"'\"''",
        "c1",
    );
    j.result(102.0, "command", "c1", 30_000, Some(false));
    j.raw_call(103.0, "command", "bash -lc \"rg -n foo crates\"", "c2");
    j.result(104.0, "command", "c2", 10, Some(false));
    j.call(
        105.0,
        "file_change",
        json!({"changes":[{"path":"/work/repo/src/lib.rs","kind":"update"}]}),
        "c3",
        None,
    );
    j.result(106.0, "file_change", "c3", 10, None);
    j.raw_call(107.0, "command", "sed -n '1,40p' src/lib.rs", "c4");
    j.result(108.0, "command", "c4", 10, Some(true));
    j.raw_call(
        109.0,
        "command",
        "apply_patch <<'EOF'\n*** Begin Patch\n*** Add File: src/new.rs\n+x\n*** End Patch\nEOF",
        "c5",
    );
    j.result(110.0, "command", "c5", 10, Some(false));
    j.raw_call(111.0, "command", "echo 'unterminated", "c6");
    j.call(112.0, "agent_run_worker/finish", json!({}), "c7", None);
    let measured = measure(&inputs(Harness::Codex, false), &j.rows);
    let work = &measured.work;
    assert_eq!(work.tool_calls, Some(6));
    assert_eq!(work.failed_tool_calls, Some(1));
    assert_eq!(work.reads, Some(2));
    assert_eq!(work.ranged_reads, Some(2));
    assert_eq!(work.median_range_lines, Some(90.5));
    // The second read follows an edit of the same file.
    assert_eq!(work.rereads, Some(0));
    assert_eq!(work.edits, Some(2));
    assert_eq!(work.shell_calls, Some(5));
    assert_eq!(work.shell_unparsed, Some(1));
    assert_eq!(work.shell_edits, Some(0));
    assert_eq!(work.shell_reads, None);
    assert_eq!(work.shell_log_reads, None);
    assert_eq!(work.shell_searches, None);
    assert_eq!(work.turns_with_tools, None);
    assert_eq!(work.huge_outputs, Some(1));
}

#[test]
fn opencode_tools_and_patch_targets() {
    let mut j = Journal::new();
    j.call(
        101.0,
        "read",
        json!({"filePath":"/work/repo/a.ts","offset":0,"limit":100}),
        "o1",
        Some("msg_1"),
    );
    j.call(101.0, "grep", json!({"pattern":"x"}), "o2", Some("msg_1"));
    j.result(102.0, "read", "o1", 10, Some(false));
    j.result(102.0, "grep", "o2", 10, Some(false));
    j.call(
        103.0,
        "patch",
        json!({"patchText":"*** Begin Patch\n*** Update File: a.ts\n@@\n*** End Patch"}),
        "o3",
        Some("msg_2"),
    );
    j.result(104.0, "patch", "o3", 10, Some(false));
    j.call(
        105.0,
        "bash",
        json!({"command":"grep -rn x src > .scratch/out.txt"}),
        "o4",
        Some("msg_3"),
    );
    j.result(106.0, "bash", "o4", 10, Some(false));
    j.call(
        107.0,
        "agent_run_worker_finish",
        json!({}),
        "o5",
        Some("msg_4"),
    );
    let measured = measure(&inputs(Harness::OpenCode, true), &j.rows);
    let work = &measured.work;
    assert_eq!(work.tool_calls, Some(4));
    assert_eq!(work.reads, Some(1));
    assert_eq!(work.ranged_reads, Some(1));
    assert_eq!(work.edits, Some(1));
    assert_eq!(work.shell_searches, Some(1));
    assert_eq!(work.turns_with_tools, Some(3));
    assert_eq!(work.batched_turns, Some(1));
    assert_eq!(measured.first_edit_at, Some(103.0));
}

#[test]
fn chunked_inputs_and_results_are_joined() {
    let mut j = Journal::new();
    let command = format!("cat {}", "a".repeat(20));
    j.push(101.0, "tool_call", "Bash", "", "t1", None);
    let input = json!({"command":command}).to_string();
    let (head, tail) = input.split_at(10);
    j.push(101.1, "tool_call", "Bash", head, "t1", None);
    j.push(101.1, "tool_call", "Bash", tail, "t1", None);
    j.push(
        102.0,
        "tool_result",
        "Bash",
        &"y".repeat(16_384),
        "t1",
        None,
    );
    j.push(102.0, "tool_result", "Bash", &"y".repeat(4_000), "t1", None);
    let measured = measure(&inputs(Harness::ClaudeCode, false), &j.rows);
    assert_eq!(measured.work.reads, Some(1));
    assert_eq!(measured.work.huge_outputs, Some(1));
    assert_eq!(measured.work.tool_calls, Some(1));
}

#[test]
fn scratch_paths_follow_the_contract() {
    let tmp = Some(Path::new("/home/u/tmp"));
    assert!(is_scratch("/tmp/x", None));
    assert!(is_scratch("/home/u/tmp/a", tmp));
    assert!(is_scratch("/work/.scratch/log", None));
    assert!(is_scratch("/dev/null", None));
    assert!(!is_scratch("?", None));
    assert!(!is_scratch("/tmpfoo/x", None));
    assert!(!is_scratch("/work/repo/a", tmp));
}
