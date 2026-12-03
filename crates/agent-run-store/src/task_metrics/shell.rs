//! Shell command classification for work metrics v1 (`docs/task-records.md`
//! section 6.3).
//!
//! A command is tokenized with POSIX quoting, split into segments on control
//! operators, stripped of wrapper prefixes and classified segment by segment.
//! Text inside command substitutions, subshells and wrapper shells (`bash -lc`)
//! is classified recursively. Nothing touches the filesystem: paths stay
//! lexical, and command text never leaves the projection.

use std::path::{Component, Path, PathBuf};

/// Unknown target of an edit or read whose files cannot be determined.
pub const UNKNOWN: &str = "?";

/// Maximum recursion depth for substitutions and wrapper shells.
const MAX_DEPTH: usize = 8;

/// Class of one classified segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    /// Codex `apply_patch`: an edit event, never a shell edit.
    ApplyPatch,
    /// A file-modifying command or an edit-target redirection.
    Edit,
    /// A file-reading command with at least one file operand.
    Read,
    /// A search or listing command.
    Search,
    /// A test runner invocation.
    Test,
    /// Waiting or output polling.
    Poll,
    /// Everything else.
    Other,
}

/// A read range of one segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Range {
    /// Known number of lines, when the form determines it.
    pub lines: Option<u64>,
}

/// One classified segment of a shell call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Segment {
    /// The first matching class.
    pub class: Class,
    /// Normalized targets (paths or [`UNKNOWN`]).
    pub targets: Vec<String>,
    /// Whether the targets were defaulted to the working directory.
    pub implicit_target: bool,
    /// Explicit read range, when the segment is a ranged read.
    pub range: Option<Range>,
    /// Command words after prefix stripping, joined by single spaces (tests).
    pub key: String,
}

/// Result of classifying one shell call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Analysis {
    /// Quoting or a heredoc was unbalanced.
    Unparsed,
    /// The classified segments in source order (`cd` segments omitted).
    Parsed(Vec<Segment>),
}

/// Classifies `command`, resolving relative paths against `workdir`.
///
/// `scratch` decides whether a normalized path is scratch (section 6.4). A
/// redirection to a scratch path (`2>/dev/null`, `> /tmp/log`) is not an edit
/// target, so the segment keeps its command class; scratch edits never count.
pub fn classify(command: &str, workdir: &Path, scratch: &dyn Fn(&str) -> bool) -> Analysis {
    let mut base = workdir.to_path_buf();
    let mut out = Vec::new();
    let context = Context { scratch };
    match classify_into(command, &mut base, 0, &mut out, &context) {
        Ok(()) => Analysis::Parsed(out),
        Err(Unbalanced) => Analysis::Unparsed,
    }
}

/// Classification context shared by nested scripts.
struct Context<'a> {
    scratch: &'a dyn Fn(&str) -> bool,
}

/// Unbalanced quoting, substitution or heredoc.
#[derive(Debug)]
struct Unbalanced;

/// A lexical redirection of one raw segment.
#[derive(Debug, Clone)]
struct Redirect {
    op: String,
    target: String,
}

/// One raw segment before classification.
#[derive(Debug, Clone, Default)]
struct Raw {
    words: Vec<String>,
    redirects: Vec<Redirect>,
    stdin: Vec<String>,
    receives_pipe: bool,
    /// Index of the pipeline this segment belongs to.
    pipeline: usize,
}

/// Nested text found while lexing, classified in source order.
#[derive(Debug)]
enum Item {
    Segment(Raw),
    Nested(String),
}

/// Lexes `text` into raw segments and nested scripts.
struct Lexer<'a> {
    chars: Vec<char>,
    pos: usize,
    items: Vec<Item>,
    current: Raw,
    word: String,
    in_word: bool,
    pending_heredocs: Vec<(String, bool)>,
    pipeline: usize,
    _text: &'a str,
}

impl<'a> Lexer<'a> {
    fn new(text: &'a str) -> Self {
        Self {
            chars: text.chars().collect(),
            pos: 0,
            items: Vec::new(),
            current: Raw::default(),
            word: String::new(),
            in_word: false,
            pending_heredocs: Vec::new(),
            pipeline: 0,
            _text: text,
        }
    }

    fn peek(&self, offset: usize) -> Option<char> {
        self.chars.get(self.pos + offset).copied()
    }

    /// Ends the current word, if any.
    fn end_word(&mut self) {
        if self.in_word {
            let word = std::mem::take(&mut self.word);
            self.current.words.push(word);
            self.in_word = false;
        }
    }

    /// Ends the current segment; `pipe` marks the next one as receiving a pipe.
    fn end_segment(&mut self, pipe: bool) {
        self.end_word();
        let mut segment = std::mem::take(&mut self.current);
        if segment.words.is_empty() && segment.redirects.is_empty() && segment.stdin.is_empty() {
            self.current.receives_pipe = pipe;
            if !pipe {
                self.pipeline += 1;
            }
            self.current.pipeline = self.pipeline;
            return;
        }
        segment.pipeline = self.pipeline;
        self.items.push(Item::Segment(segment));
        if !pipe {
            self.pipeline += 1;
        }
        self.current.receives_pipe = pipe;
        self.current.pipeline = self.pipeline;
    }

    /// Reads a balanced `$( … )` or `( … )` body after its opening parenthesis.
    fn balanced_parens(&mut self) -> Result<String, Unbalanced> {
        let mut depth = 1usize;
        let mut body = String::new();
        while let Some(c) = self.peek(0) {
            self.pos += 1;
            match c {
                '\\' => {
                    body.push(c);
                    if let Some(next) = self.peek(0) {
                        body.push(next);
                        self.pos += 1;
                    }
                }
                '\'' => {
                    body.push(c);
                    loop {
                        let Some(next) = self.peek(0) else {
                            return Err(Unbalanced);
                        };
                        self.pos += 1;
                        body.push(next);
                        if next == '\'' {
                            break;
                        }
                    }
                }
                '"' => {
                    body.push(c);
                    loop {
                        let Some(next) = self.peek(0) else {
                            return Err(Unbalanced);
                        };
                        self.pos += 1;
                        body.push(next);
                        if next == '\\' {
                            if let Some(escaped) = self.peek(0) {
                                body.push(escaped);
                                self.pos += 1;
                            }
                        } else if next == '"' {
                            break;
                        }
                    }
                }
                '(' => {
                    depth += 1;
                    body.push(c);
                }
                ')' => {
                    depth -= 1;
                    if depth == 0 {
                        return Ok(body);
                    }
                    body.push(c);
                }
                _ => body.push(c),
            }
        }
        Err(Unbalanced)
    }

    /// Reads a backtick substitution body after its opening backtick.
    fn backtick(&mut self) -> Result<String, Unbalanced> {
        let mut body = String::new();
        while let Some(c) = self.peek(0) {
            self.pos += 1;
            match c {
                '\\' => {
                    if let Some(next) = self.peek(0) {
                        body.push(next);
                        self.pos += 1;
                    }
                }
                '`' => return Ok(body),
                _ => body.push(c),
            }
        }
        Err(Unbalanced)
    }

    /// Consumes heredoc bodies declared on the line that just ended.
    fn read_heredocs(&mut self) -> Result<(), Unbalanced> {
        let pending = std::mem::take(&mut self.pending_heredocs);
        for (delimiter, strip_tabs) in pending {
            let mut body = String::new();
            let mut found = false;
            while self.pos < self.chars.len() {
                let mut line = String::new();
                while let Some(c) = self.peek(0) {
                    self.pos += 1;
                    if c == '\n' {
                        break;
                    }
                    line.push(c);
                }
                let compared = if strip_tabs {
                    line.trim_start_matches('\t')
                } else {
                    line.as_str()
                };
                if compared == delimiter {
                    found = true;
                    break;
                }
                body.push_str(&line);
                body.push('\n');
            }
            if !found {
                return Err(Unbalanced);
            }
            // The body belongs to the most recent segment that declared it.
            let target = self.items.iter_mut().rev().find_map(|item| match item {
                Item::Segment(raw) if raw.redirects.iter().any(|r| r.op.starts_with("<<")) => {
                    Some(raw)
                }
                _ => None,
            });
            match target {
                Some(raw) => raw.stdin.push(body),
                None => self.current.stdin.push(body),
            }
        }
        Ok(())
    }

    /// Reads a redirection target word (quotes removed).
    fn target_word(&mut self) -> Result<String, Unbalanced> {
        while matches!(self.peek(0), Some(' ' | '\t')) {
            self.pos += 1;
        }
        let mut word = String::new();
        while let Some(c) = self.peek(0) {
            match c {
                ' ' | '\t' | '\n' | ';' | '&' | '|' | '<' | '>' | '(' | ')' => break,
                '\'' => {
                    self.pos += 1;
                    loop {
                        let Some(next) = self.peek(0) else {
                            return Err(Unbalanced);
                        };
                        self.pos += 1;
                        if next == '\'' {
                            break;
                        }
                        word.push(next);
                    }
                }
                '"' => {
                    self.pos += 1;
                    loop {
                        let Some(next) = self.peek(0) else {
                            return Err(Unbalanced);
                        };
                        self.pos += 1;
                        if next == '\\' {
                            if let Some(escaped) = self.peek(0) {
                                word.push(escaped);
                                self.pos += 1;
                            }
                        } else if next == '"' {
                            break;
                        } else {
                            word.push(next);
                        }
                    }
                }
                '\\' => {
                    self.pos += 1;
                    if let Some(next) = self.peek(0) {
                        word.push(next);
                        self.pos += 1;
                    }
                }
                _ => {
                    word.push(c);
                    self.pos += 1;
                }
            }
        }
        Ok(word)
    }

    /// Records a redirection whose operator starts at the current position.
    fn redirect(&mut self, op: String) -> Result<(), Unbalanced> {
        if op.starts_with("<<") && op != "<<<" {
            let strip = op == "<<-";
            let delimiter = self.target_word()?;
            if delimiter.is_empty() {
                return Err(Unbalanced);
            }
            self.pending_heredocs.push((delimiter.clone(), strip));
            self.current.redirects.push(Redirect {
                op,
                target: delimiter,
            });
            return Ok(());
        }
        let target = self.target_word()?;
        if target.is_empty() {
            return Ok(());
        }
        if op == "<<<" {
            self.current.stdin.push(target);
            return Ok(());
        }
        self.current.redirects.push(Redirect { op, target });
        Ok(())
    }

    /// Lexes the whole text.
    fn run(mut self) -> Result<Vec<Item>, Unbalanced> {
        while let Some(c) = self.peek(0) {
            match c {
                '\\' => {
                    self.pos += 1;
                    match self.peek(0) {
                        Some('\n') => self.pos += 1,
                        Some(next) => {
                            self.word.push(next);
                            self.in_word = true;
                            self.pos += 1;
                        }
                        None => {}
                    }
                }
                '\'' => {
                    self.pos += 1;
                    self.in_word = true;
                    loop {
                        let Some(next) = self.peek(0) else {
                            return Err(Unbalanced);
                        };
                        self.pos += 1;
                        if next == '\'' {
                            break;
                        }
                        self.word.push(next);
                    }
                }
                '"' => {
                    self.pos += 1;
                    self.in_word = true;
                    loop {
                        let Some(next) = self.peek(0) else {
                            return Err(Unbalanced);
                        };
                        self.pos += 1;
                        match next {
                            '\\' => {
                                if let Some(escaped) = self.peek(0) {
                                    if !matches!(escaped, '"' | '\\' | '$' | '`' | '\n') {
                                        self.word.push('\\');
                                    }
                                    if escaped != '\n' {
                                        self.word.push(escaped);
                                    }
                                    self.pos += 1;
                                }
                            }
                            '"' => break,
                            '$' if self.peek(0) == Some('(') && self.peek(1) != Some('(') => {
                                self.pos += 1;
                                let body = self.balanced_parens()?;
                                self.word.push_str("$(…)");
                                self.items.push(Item::Nested(body));
                            }
                            '`' => {
                                let body = self.backtick()?;
                                self.word.push_str("$(…)");
                                self.items.push(Item::Nested(body));
                            }
                            _ => self.word.push(next),
                        }
                    }
                }
                '$' if self.peek(1) == Some('(') && self.peek(2) != Some('(') => {
                    self.pos += 2;
                    let body = self.balanced_parens()?;
                    self.word.push_str("$(…)");
                    self.in_word = true;
                    self.items.push(Item::Nested(body));
                }
                '$' if self.peek(1) == Some('(') => {
                    // Arithmetic expansion: literal, not a command.
                    self.pos += 2;
                    let body = self.balanced_parens()?;
                    self.word.push_str("$(");
                    self.word.push_str(&body);
                    self.word.push(')');
                    self.in_word = true;
                }
                '`' => {
                    self.pos += 1;
                    let body = self.backtick()?;
                    self.word.push_str("$(…)");
                    self.in_word = true;
                    self.items.push(Item::Nested(body));
                }
                '(' if !self.in_word => {
                    self.pos += 1;
                    let body = self.balanced_parens()?;
                    self.end_segment(false);
                    self.items.push(Item::Nested(body));
                }
                ')' => {
                    // Stray closer (for example a `case` pattern): a separator.
                    self.pos += 1;
                    self.end_segment(false);
                }
                '#' if !self.in_word => {
                    while let Some(next) = self.peek(0) {
                        if next == '\n' {
                            break;
                        }
                        self.pos += 1;
                    }
                }
                ' ' | '\t' | '\r' => {
                    self.pos += 1;
                    self.end_word();
                }
                '\n' => {
                    self.pos += 1;
                    self.end_segment(false);
                    self.read_heredocs()?;
                }
                ';' => {
                    self.pos += 1;
                    if self.peek(0) == Some(';') {
                        self.pos += 1;
                    }
                    self.end_segment(false);
                }
                '&' => {
                    if self.peek(1) == Some('&') {
                        self.pos += 2;
                        self.end_segment(false);
                    } else if self.peek(1) == Some('>') {
                        self.end_word();
                        let op = if self.peek(2) == Some('>') {
                            self.pos += 3;
                            "&>>"
                        } else {
                            self.pos += 2;
                            "&>"
                        };
                        self.redirect(op.into())?;
                    } else {
                        self.pos += 1;
                        self.end_segment(false);
                    }
                }
                '|' => {
                    if self.peek(1) == Some('|') {
                        self.pos += 2;
                        self.end_segment(false);
                    } else {
                        self.pos += if self.peek(1) == Some('&') { 2 } else { 1 };
                        self.end_segment(true);
                    }
                }
                '>' | '<' => {
                    // A leading all-digit word is the redirected descriptor.
                    if self.in_word && self.word.chars().all(|c| c.is_ascii_digit()) {
                        self.word.clear();
                        self.in_word = false;
                    } else {
                        self.end_word();
                    }
                    let mut op = String::from(c);
                    self.pos += 1;
                    while let Some(next) = self.peek(0) {
                        let extend = match (op.as_str(), next) {
                            (">", '>') | (">", '|') | (">", '&') => true,
                            ("<", '<') | ("<<", '<') | ("<<", '-') | ("<", '&') => true,
                            (">>", '&') => false,
                            _ => false,
                        };
                        if !extend {
                            break;
                        }
                        op.push(next);
                        self.pos += 1;
                    }
                    if op.ends_with('&') {
                        // Descriptor duplication (`2>&1`, `>&2`, `<&3`): not a path.
                        let _ = self.target_word()?;
                        continue;
                    }
                    self.redirect(op)?;
                }
                _ => {
                    self.word.push(c);
                    self.in_word = true;
                    self.pos += 1;
                }
            }
        }
        self.end_segment(false);
        if !self.pending_heredocs.is_empty() {
            return Err(Unbalanced);
        }
        Ok(self.items)
    }
}

/// Classifies `text` into `out`, updating `base` for `cd`/`pushd`.
fn classify_into(
    text: &str,
    base: &mut PathBuf,
    depth: usize,
    out: &mut Vec<Segment>,
    context: &Context<'_>,
) -> Result<(), Unbalanced> {
    if depth > MAX_DEPTH {
        return Ok(());
    }
    let items = Lexer::new(text).run()?;
    // Group raw segments by pipeline for range propagation.
    let mut pending: Vec<(Raw, Segment)> = Vec::new();
    let flush = |pending: &mut Vec<(Raw, Segment)>, out: &mut Vec<Segment>| {
        apply_pipeline_ranges(pending);
        out.extend(pending.drain(..).map(|(_, segment)| segment));
    };
    for item in items {
        match item {
            Item::Nested(body) => {
                flush(&mut pending, out);
                let mut nested_base = base.clone();
                classify_into(&body, &mut nested_base, depth + 1, out, context)?;
            }
            Item::Segment(raw) => {
                if pending
                    .last()
                    .is_some_and(|(last, _)| last.pipeline != raw.pipeline)
                {
                    flush(&mut pending, out);
                }
                let mut words = raw.words.clone();
                strip_prefixes(&mut words);
                let Some(first) = words.first() else {
                    let segment = classify_segment(&raw, &words, base, context);
                    if !segment.targets.is_empty() {
                        pending.push((raw, segment));
                    }
                    continue;
                };
                let command = basename(first);
                if matches!(command.as_str(), "cd" | "pushd") {
                    if let Some(dir) = words.get(1).filter(|dir| *dir != "-") {
                        *base = PathBuf::from(normalize(dir, base));
                    } else if words.len() == 1 {
                        *base = PathBuf::from("~");
                    }
                    continue;
                }
                if is_shell(&command)
                    && let Some(script) = shell_script(&words)
                {
                    flush(&mut pending, out);
                    let mut nested_base = base.clone();
                    classify_into(&script, &mut nested_base, depth + 1, out, context)?;
                    continue;
                }
                let segment = classify_segment(&raw, &words, base, context);
                pending.push((raw, segment));
            }
        }
    }
    flush(&mut pending, out);
    Ok(())
}

/// Whether `command` is a wrapper shell.
fn is_shell(command: &str) -> bool {
    matches!(command, "bash" | "sh" | "zsh" | "dash")
}

/// The script of `bash -lc SCRIPT`, when the option cluster contains `c`.
fn shell_script(words: &[String]) -> Option<String> {
    let mut index = 1;
    while let Some(word) = words.get(index) {
        if word.starts_with('-') && !word.starts_with("--") && word.len() > 1 {
            if word[1..].contains('c') {
                return words.get(index + 1).cloned();
            }
            index += 1;
            continue;
        }
        return None;
    }
    None
}

/// Last path component of a command word.
fn basename(word: &str) -> String {
    word.rsplit('/').next().unwrap_or(word).to_owned()
}

/// Whether `word` is a `NAME=value` assignment.
fn is_assignment(word: &str) -> bool {
    let Some((name, _)) = word.split_once('=') else {
        return false;
    };
    !name.is_empty()
        && name
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Removes wrapper prefixes (section 6.3 step 4), repeatedly.
fn strip_prefixes(words: &mut Vec<String>) {
    loop {
        let Some(first) = words.first() else { return };
        let command = basename(first);
        if is_assignment(first) {
            words.remove(0);
            continue;
        }
        match command.as_str() {
            "if" | "then" | "else" | "elif" | "fi" | "do" | "done" | "while" | "until" | "!"
            | "{" | "}" | "time" | "command" | "exec" | "nohup" => {
                words.remove(0);
                while command == "time" && words.first().is_some_and(|w| w == "-p") {
                    words.remove(0);
                }
            }
            "for" | "select" | "case" | "esac" => {
                words.clear();
            }
            "env" => {
                words.remove(0);
                while let Some(word) = words.first() {
                    if word == "-u" || word == "--unset" || word == "-C" || word == "--chdir" {
                        words.remove(0);
                        if !words.is_empty() {
                            words.remove(0);
                        }
                    } else if word.starts_with('-') || is_assignment(word) {
                        words.remove(0);
                    } else {
                        break;
                    }
                }
            }
            "sudo" => {
                words.remove(0);
                while let Some(word) = words.first() {
                    if matches!(
                        word.as_str(),
                        "-u" | "-g" | "-C" | "-D" | "-h" | "-p" | "-r" | "-t" | "-U" | "-T"
                    ) {
                        words.remove(0);
                        if !words.is_empty() {
                            words.remove(0);
                        }
                    } else if word.starts_with('-') {
                        words.remove(0);
                    } else {
                        break;
                    }
                }
            }
            "timeout" => {
                words.remove(0);
                while let Some(word) = words.first() {
                    if matches!(word.as_str(), "-s" | "-k" | "--signal" | "--kill-after") {
                        words.remove(0);
                        if !words.is_empty() {
                            words.remove(0);
                        }
                    } else if word.starts_with('-') {
                        words.remove(0);
                    } else {
                        break;
                    }
                }
                if !words.is_empty() {
                    words.remove(0);
                }
            }
            "nice" => {
                words.remove(0);
                if words.first().is_some_and(|w| w == "-n") {
                    words.remove(0);
                    if !words.is_empty() {
                        words.remove(0);
                    }
                } else if words.first().is_some_and(|w| {
                    w.starts_with('-') && w[1..].chars().all(|c| c.is_ascii_digit())
                }) {
                    words.remove(0);
                }
            }
            "stdbuf" => {
                words.remove(0);
                while let Some(word) = words.first() {
                    if matches!(word.as_str(), "-i" | "-o" | "-e") {
                        words.remove(0);
                        if !words.is_empty() {
                            words.remove(0);
                        }
                    } else if word.starts_with('-') {
                        words.remove(0);
                    } else {
                        break;
                    }
                }
            }
            _ => return,
        }
    }
}

/// Whether a redirection operator writes its target.
fn is_edit_redirect(op: &str) -> bool {
    matches!(op, ">" | ">>" | ">|" | "&>" | "&>>")
}

/// Options that consume the next word, per command (section 6.3 operand rules).
fn takes_value(command: &str, option: &str) -> bool {
    let common = matches!(option, "-e" | "-f");
    match command {
        "head" | "tail" => matches!(option, "-n" | "-c" | "--lines" | "--bytes"),
        "grep" | "egrep" | "fgrep" => {
            common
                || matches!(
                    option,
                    "-A" | "-B"
                        | "-C"
                        | "-m"
                        | "-d"
                        | "-D"
                        | "--regexp"
                        | "--file"
                        | "--after-context"
                        | "--before-context"
                        | "--context"
                        | "--max-count"
                        | "--include"
                        | "--exclude"
                        | "--exclude-dir"
                        | "--label"
                )
        }
        "rg" | "ag" | "ack" => {
            common
                || matches!(
                    option,
                    "-A" | "-B"
                        | "-C"
                        | "-m"
                        | "-g"
                        | "-t"
                        | "-T"
                        | "-j"
                        | "-M"
                        | "--glob"
                        | "--iglob"
                        | "--type"
                        | "--type-not"
                        | "--regexp"
                        | "--file"
                        | "--after-context"
                        | "--before-context"
                        | "--context"
                        | "--max-count"
                        | "--max-columns"
                        | "--threads"
                        | "--sort"
                        | "--sortr"
                        | "--max-depth"
                )
        }
        "sed" => matches!(option, "-e" | "-f" | "-l" | "--expression" | "--file"),
        "awk" | "gawk" => matches!(
            option,
            "-f" | "-v" | "-F" | "-i" | "--file" | "--assign" | "--field-separator"
        ),
        "nl" => matches!(
            option,
            "-b" | "-d" | "-f" | "-h" | "-i" | "-l" | "-n" | "-s" | "-v" | "-w"
        ),
        "tree" => matches!(option, "-L" | "-I" | "-P" | "-o"),
        "fd" => matches!(
            option,
            "-e" | "-E"
                | "-t"
                | "-d"
                | "-x"
                | "-X"
                | "-S"
                | "--type"
                | "--extension"
                | "--exclude"
                | "--max-depth"
                | "--min-depth"
                | "--size"
                | "--exec"
                | "--exec-batch"
        ),
        "truncate" => matches!(option, "-s" | "-r" | "--size" | "--reference"),
        "bat" => matches!(
            option,
            "-r" | "-l" | "--line-range" | "--language" | "--style"
        ),
        "less" | "more" | "cat" | "wc" | "tac" | "tee" | "ls" => false,
        "perl" | "ruby" | "node" | "php" | "python" | "python3" => {
            matches!(option, "-e" | "-c" | "-E" | "-r" | "-m")
        }
        _ => false,
    }
}

/// Parsed command arguments: options seen, option values and operands.
#[derive(Default)]
struct Args {
    options: Vec<String>,
    values: Vec<(String, String)>,
    operands: Vec<String>,
}

impl Args {
    fn has(&self, option: &str) -> bool {
        self.options.iter().any(|o| o == option)
    }

    fn value(&self, option: &str) -> Option<&str> {
        self.values
            .iter()
            .find(|(name, _)| name == option)
            .map(|(_, value)| value.as_str())
    }

    /// Whether a short option cluster contains `letter`.
    fn cluster_has(&self, letter: char) -> bool {
        self.options.iter().any(|o| {
            o.starts_with('-')
                && !o.starts_with("--")
                && o[1..]
                    .chars()
                    .take_while(|c| c.is_ascii_alphabetic())
                    .any(|c| c == letter)
        })
    }
}

/// Splits `words` (command word excluded) into options, values and operands.
fn parse_args(command: &str, words: &[String]) -> Args {
    let mut args = Args::default();
    let mut index = 0;
    let mut operands_only = false;
    while let Some(word) = words.get(index) {
        index += 1;
        if operands_only || word == "-" || !word.starts_with('-') {
            args.operands.push(word.clone());
            continue;
        }
        if word == "--" {
            operands_only = true;
            continue;
        }
        if let Some((name, value)) = word.split_once('=')
            && name.starts_with("--")
        {
            args.options.push(name.to_owned());
            args.values.push((name.to_owned(), value.to_owned()));
            continue;
        }
        args.options.push(word.clone());
        if takes_value(command, word) {
            if let Some(value) = words.get(index) {
                args.values.push((word.clone(), value.clone()));
                index += 1;
            }
        } else if !word.starts_with("--") && word.len() > 2 {
            // Attached value of a value-taking short option (`-n5`, `-A3`).
            let short = &word[..2];
            if takes_value(command, short) {
                args.values.push((short.to_owned(), word[2..].to_owned()));
            }
        }
    }
    args
}

/// Lexically resolves `target` against `base` (section 6.4).
pub fn normalize(target: &str, base: &Path) -> String {
    if target == UNKNOWN {
        return UNKNOWN.into();
    }
    let joined = if target.starts_with('/') || target.starts_with('~') || target.starts_with('$') {
        PathBuf::from(target)
    } else {
        base.join(target)
    };
    let mut parts: Vec<String> = Vec::new();
    let mut absolute = false;
    for component in joined.components() {
        match component {
            Component::RootDir => absolute = true,
            Component::CurDir => {}
            Component::ParentDir => {
                if parts.last().is_some_and(|last| last != "..") {
                    parts.pop();
                } else if !absolute {
                    parts.push("..".into());
                }
            }
            Component::Normal(part) => parts.push(part.to_string_lossy().into_owned()),
            Component::Prefix(_) => {}
        }
    }
    let body = parts.join("/");
    if absolute {
        format!("/{body}")
    } else if body.is_empty() {
        ".".into()
    } else {
        body
    }
}

/// Interpreter write patterns (section 6.3 `edit`).
fn has_write_pattern(code: &str) -> bool {
    const PATTERNS: [&str; 9] = [
        ".write_text(",
        ".write_bytes(",
        "writeFile",
        "writeFileSync",
        "appendFile",
        "File.write",
        "shutil.copy",
        "os.replace",
        "os.rename",
    ];
    PATTERNS.iter().any(|p| code.contains(p)) || open_modes(code).iter().any(|m| is_write_mode(m))
}

/// Interpreter read patterns (section 6.3 `read`).
fn has_read_pattern(code: &str) -> bool {
    const PATTERNS: [&str; 4] = ["read_text", "readFile", "readFileSync", "File.read"];
    PATTERNS.iter().any(|p| code.contains(p))
        || open_modes(code).iter().any(|m| !is_write_mode(m))
        || (code.contains("open(") && open_modes(code).is_empty())
}

/// Whether an `open()` mode string writes.
fn is_write_mode(mode: &str) -> bool {
    mode.chars().any(|c| matches!(c, 'w' | 'a' | 'x' | '+'))
}

/// The literal mode strings of `open(…)` calls; a call without a literal
/// second argument contributes `"r"`.
fn open_modes(code: &str) -> Vec<String> {
    let mut modes = Vec::new();
    let mut rest = code;
    while let Some(index) = rest.find("open(") {
        rest = &rest[index + 5..];
        let mut depth = 1usize;
        let mut end = rest.len();
        for (offset, c) in rest.char_indices() {
            match c {
                '(' => depth += 1,
                ')' => {
                    depth -= 1;
                    if depth == 0 {
                        end = offset;
                        break;
                    }
                }
                _ => {}
            }
        }
        let call = &rest[..end];
        let mode = call
            .split(',')
            .skip(1)
            .map(str::trim)
            .find_map(|argument| {
                let argument = argument.strip_prefix("mode=").unwrap_or(argument);
                let quote = argument
                    .chars()
                    .next()
                    .filter(|c| *c == '\'' || *c == '"')?;
                let inner = &argument[1..];
                inner.find(quote).map(|close| inner[..close].to_owned())
            })
            .unwrap_or_else(|| "r".into());
        modes.push(mode);
    }
    modes
}

/// Interpreter commands whose code can read or write files.
fn is_interpreter(command: &str) -> bool {
    matches!(
        command,
        "python" | "python3" | "perl" | "node" | "ruby" | "php"
    ) || command.starts_with("python3.")
}

/// The interpreter code of a segment: `-c`/`-e` values, heredoc or stdin.
fn interpreter_code(raw: &Raw, args: &Args) -> String {
    let mut code = String::new();
    for (name, value) in &args.values {
        if matches!(name.as_str(), "-c" | "-e" | "-E" | "-r") {
            code.push_str(value);
            code.push('\n');
        }
    }
    for text in &raw.stdin {
        code.push_str(text);
        code.push('\n');
    }
    code
}

/// Paths named on `*** Add/Update/Delete File:` lines of a patch.
pub fn patch_targets(text: &str) -> Vec<String> {
    text.lines()
        .filter_map(|line| {
            let line = line.trim();
            ["*** Add File:", "*** Update File:", "*** Delete File:"]
                .iter()
                .find_map(|prefix| line.strip_prefix(prefix))
                .map(|path| path.trim().to_owned())
                .filter(|path| !path.is_empty())
        })
        .collect()
}

/// A `sed -n` print script range.
fn sed_range(script: &str) -> Option<Range> {
    let script = script.trim();
    let body = script.strip_suffix('p')?;
    let (start, end) = match body.split_once(',') {
        Some((start, end)) => (start.trim(), Some(end.trim())),
        None => (body.trim(), None),
    };
    let start: u64 = start.parse().ok()?;
    match end {
        None => Some(Range { lines: Some(1) }),
        Some("$") => Some(Range { lines: None }),
        Some(end) => {
            let end: u64 = end.parse().ok()?;
            Some(Range {
                lines: Some(end.saturating_sub(start).saturating_add(1)),
            })
        }
    }
}

/// The `head`/`tail` line count range, when one is given.
fn head_tail_range(args: &Args) -> Option<Range> {
    if let Some(value) = args.value("-n").or(args.value("--lines")) {
        let value = value.trim_start_matches(['+', '-']);
        return Some(Range {
            lines: value.parse().ok(),
        });
    }
    args.options
        .iter()
        .find(|o| o.len() > 1 && o.starts_with('-') && o[1..].chars().all(|c| c.is_ascii_digit()))
        .map(|o| Range {
            lines: o[1..].parse().ok(),
        })
}

/// Classifies one stripped segment (section 6.3 step 7).
fn classify_segment(raw: &Raw, words: &[String], base: &Path, context: &Context<'_>) -> Segment {
    let key = words.join(" ");
    let redirect_targets: Vec<String> = raw
        .redirects
        .iter()
        .filter(|r| is_edit_redirect(&r.op))
        .map(|r| normalize(&r.target, base))
        .filter(|target| !(context.scratch)(target))
        .collect();
    let input_files: Vec<String> = raw
        .redirects
        .iter()
        .filter(|r| r.op == "<")
        .map(|r| r.target.clone())
        .collect();
    let segment = |class: Class, targets: Vec<String>| Segment {
        class,
        targets,
        implicit_target: false,
        range: None,
        key: key.clone(),
    };
    let Some(first) = words.first() else {
        return segment(Class::Edit, redirect_targets);
    };
    let command = basename(first);
    let rest = &words[1..];
    let args = parse_args(&command, rest);
    let resolve = |paths: &[String]| -> Vec<String> {
        paths.iter().map(|path| normalize(path, base)).collect()
    };
    // 1. apply_patch.
    if matches!(command.as_str(), "apply_patch" | "applypatch") {
        let mut text = raw.stdin.join("\n");
        for operand in &args.operands {
            text.push('\n');
            text.push_str(operand);
        }
        return segment(Class::ApplyPatch, resolve(&patch_targets(&text)));
    }
    // 2. edit.
    let git_sub = (command == "git")
        .then(|| args.operands.first().cloned())
        .flatten();
    let edit = match command.as_str() {
        "sed" if args.cluster_has('i') || args.has("--in-place") => {
            let operands = if args.value("-e").is_some()
                || args.value("--expression").is_some()
                || args.value("-f").is_some()
            {
                args.operands.clone()
            } else {
                args.operands.iter().skip(1).cloned().collect()
            };
            Some(resolve(&operands))
        }
        "perl" | "ruby" if args.cluster_has('i') => {
            let operands = if args.value("-e").is_some() {
                args.operands.clone()
            } else {
                args.operands.iter().skip(1).cloned().collect()
            };
            Some(resolve(&operands))
        }
        "awk" | "gawk" if args.value("-i") == Some("inplace") || args.has("-iinplace") => {
            let operands = if args.value("-f").is_some() {
                args.operands.clone()
            } else {
                args.operands.iter().skip(1).cloned().collect()
            };
            Some(resolve(&operands))
        }
        "tee" if !args.operands.is_empty() => Some(resolve(&args.operands)),
        "patch" => Some(vec![UNKNOWN.into()]),
        "git" if git_sub.as_deref() == Some("apply") => Some(vec![UNKNOWN.into()]),
        "truncate" => Some(resolve(&args.operands)),
        "dd" if args.operands.iter().any(|o| o.starts_with("of=")) => Some(
            args.operands
                .iter()
                .filter_map(|o| o.strip_prefix("of="))
                .map(|path| normalize(path, base))
                .collect(),
        ),
        _ if is_interpreter(&command) && has_write_pattern(&interpreter_code(raw, &args)) => {
            Some(vec![UNKNOWN.into()])
        }
        _ => None,
    };
    if let Some(mut targets) = edit {
        targets.extend(redirect_targets);
        return segment(Class::Edit, targets);
    }
    if !redirect_targets.is_empty() {
        return segment(Class::Edit, redirect_targets);
    }
    // 3. read.
    let follow = command == "tail"
        && (args.cluster_has('f') || args.cluster_has('F') || args.has("--follow"));
    let read_command = matches!(
        command.as_str(),
        "cat"
            | "head"
            | "tail"
            | "sed"
            | "awk"
            | "gawk"
            | "nl"
            | "less"
            | "more"
            | "wc"
            | "bat"
            | "tac"
    );
    if read_command && !follow {
        let mut files: Vec<String> = match command.as_str() {
            "sed"
                if args.value("-e").is_none()
                    && args.value("-f").is_none()
                    && args.value("--expression").is_none() =>
            {
                args.operands.iter().skip(1).cloned().collect()
            }
            "awk" | "gawk" if args.value("-f").is_none() && args.value("--file").is_none() => args
                .operands
                .iter()
                .skip(1)
                .filter(|o| !is_assignment(o))
                .cloned()
                .collect(),
            _ => args.operands.clone(),
        };
        files.extend(input_files.iter().cloned());
        if !files.is_empty() {
            let range = match command.as_str() {
                "sed" if args.cluster_has('n') => {
                    let script = args
                        .value("-e")
                        .or(args.value("--expression"))
                        .map(str::to_owned)
                        .or_else(|| args.operands.first().cloned());
                    script.as_deref().and_then(sed_range)
                }
                "head" | "tail" => head_tail_range(&args),
                _ => None,
            };
            let mut read = segment(Class::Read, resolve(&files));
            read.range = range;
            return read;
        }
    }
    if is_interpreter(&command) {
        let code = interpreter_code(raw, &args);
        if has_read_pattern(&code) && !has_write_pattern(&code) {
            return segment(Class::Read, vec![UNKNOWN.into()]);
        }
    }
    // 4. search.
    let search = |paths: Vec<String>| {
        let implicit = paths.is_empty();
        let targets = if implicit {
            vec![normalize(".", base)]
        } else {
            resolve(&paths)
        };
        Segment {
            class: Class::Search,
            targets,
            implicit_target: implicit,
            range: None,
            key: key.clone(),
        }
    };
    match command.as_str() {
        "find" => {
            let paths = rest
                .iter()
                .take_while(|w| !w.starts_with('-') && *w != "(" && *w != "!")
                .cloned()
                .collect();
            return search(paths);
        }
        "fd" => return search(args.operands.iter().skip(1).cloned().collect()),
        "ls" | "tree" | "locate" => {
            let paths = if command == "locate" {
                Vec::new()
            } else {
                args.operands.clone()
            };
            return search(paths);
        }
        "git" if matches!(git_sub.as_deref(), Some("grep" | "ls-files")) => {
            let paths: Vec<String> = args
                .operands
                .iter()
                .skip_while(|o| *o != "--")
                .skip(1)
                .cloned()
                .collect();
            return search(paths);
        }
        "rg" | "ag" | "ack" | "grep" | "egrep" | "fgrep" => {
            let pattern_given = args.value("-e").is_some()
                || args.value("-f").is_some()
                || args.value("--regexp").is_some()
                || args.value("--file").is_some();
            let paths: Vec<String> = if pattern_given {
                args.operands.clone()
            } else {
                args.operands.iter().skip(1).cloned().collect()
            };
            let ripgrep = matches!(command.as_str(), "rg" | "ag" | "ack");
            let recursive =
                args.cluster_has('r') || args.cluster_has('R') || args.has("--recursive");
            if !paths.is_empty() || (ripgrep && !raw.receives_pipe) || (!ripgrep && recursive) {
                return search(paths);
            }
        }
        _ => {}
    }
    // 5. test.
    if is_test(words) {
        return segment(Class::Test, Vec::new());
    }
    // 6. poll.
    if matches!(command.as_str(), "sleep" | "watch") || (command == "tail" && follow) {
        return segment(Class::Poll, Vec::new());
    }
    segment(Class::Other, Vec::new())
}

/// Whether the stripped words start a test runner (section 6.3 `test`).
fn is_test(words: &[String]) -> bool {
    let command = words.first().map(|w| basename(w)).unwrap_or_default();
    let second = words.get(1).map(String::as_str).unwrap_or("");
    let third = words.get(2).map(String::as_str).unwrap_or("");
    match command.as_str() {
        "cargo" => {
            matches!(second, "test" | "nextest")
                || (second == "xtask" && matches!(third, "check" | "test"))
        }
        "pytest" | "tox" | "nox" | "vitest" | "jest" | "ctest" | "bats" => true,
        c if c == "python" || c == "python3" || c.starts_with("python3.") => {
            second == "-m" && third == "pytest"
        }
        "uv" => second == "run" && third == "pytest",
        "go" => second == "test",
        "npm" | "pnpm" => second == "test" || (second == "run" && third.starts_with("test")),
        "yarn" | "bun" | "deno" => second == "test",
        "npx" => matches!(second, "vitest" | "jest") || (second == "playwright" && third == "test"),
        "make" => second.starts_with("test") || second == "check",
        "just" => second.starts_with("test"),
        "mvn" | "gradle" | "gradlew" => second == "test",
        _ => false,
    }
}

/// Applies `cat|nl FILE | sed -n/head/tail` pipeline ranges (section 6.3).
fn apply_pipeline_ranges(pending: &mut [(Raw, Segment)]) {
    if pending.len() < 2 {
        return;
    }
    let first_command = pending[0]
        .0
        .words
        .first()
        .map(|w| basename(w))
        .unwrap_or_default();
    if !matches!(first_command.as_str(), "cat" | "nl")
        || pending[0].1.class != Class::Read
        || pending[0].1.targets.len() != 1
    {
        return;
    }
    let mut range = None;
    for (raw, segment) in pending.iter().skip(1) {
        if !raw.receives_pipe || segment.class == Class::Read {
            continue;
        }
        let mut words = raw.words.clone();
        strip_prefixes(&mut words);
        let Some(first) = words.first() else { continue };
        let command = basename(first);
        let args = parse_args(&command, &words[1..]);
        let found = match command.as_str() {
            "sed" if args.cluster_has('n') => args
                .value("-e")
                .map(str::to_owned)
                .or_else(|| args.operands.first().cloned())
                .as_deref()
                .and_then(sed_range),
            "head" | "tail" => head_tail_range(&args).or(Some(Range { lines: Some(10) })),
            _ => None,
        };
        if found.is_some() {
            range = found;
            break;
        }
    }
    if range.is_some() {
        pending[0].1.range = range;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch(path: &str) -> bool {
        path.starts_with("/tmp/") || path.starts_with("/dev/")
    }

    fn run(command: &str) -> Vec<Segment> {
        match classify(command, Path::new("/work/repo"), &scratch) {
            Analysis::Parsed(segments) => segments,
            Analysis::Unparsed => panic!("unparsed: {command}"),
        }
    }

    fn classes(command: &str) -> Vec<Class> {
        run(command).iter().map(|s| s.class).collect()
    }

    #[test]
    fn unbalanced_quotes_and_heredocs_are_unparsed() {
        for command in [
            "echo 'open",
            "echo \"open",
            "cat <<EOF\nno end\n",
            "echo $(ls",
        ] {
            assert_eq!(
                classify(command, Path::new("/w"), &scratch),
                Analysis::Unparsed
            );
        }
    }

    #[test]
    fn reads_and_ranges() {
        let segments = run("sed -n '120,260p' src/lib.rs");
        assert_eq!(segments[0].class, Class::Read);
        assert_eq!(segments[0].targets, ["/work/repo/src/lib.rs"]);
        assert_eq!(segments[0].range, Some(Range { lines: Some(141) }));
        let segments = run("nl -ba src/main.rs | sed -n '1,40p'");
        assert_eq!(segments[0].class, Class::Read);
        assert_eq!(segments[0].range, Some(Range { lines: Some(40) }));
        assert_eq!(segments[1].class, Class::Other);
        let segments = run("head -n 50 a.txt");
        assert_eq!(segments[0].range, Some(Range { lines: Some(50) }));
        let segments = run("sed -n '5,$p' a.txt");
        assert_eq!(segments[0].range, Some(Range { lines: None }));
        let segments = run("cat a.txt");
        assert_eq!(segments[0].range, None);
        // A filter without operands is not a read.
        assert_eq!(
            classes("cargo test 2>&1 | head -40"),
            [Class::Test, Class::Other]
        );
        assert_eq!(classes("tail -f /tmp/log"), [Class::Poll]);
    }

    #[test]
    fn edits_and_redirections() {
        let segments = run("sed -i 's/a/b/' x.rs y.rs");
        assert_eq!(segments[0].class, Class::Edit);
        assert_eq!(segments[0].targets, ["/work/repo/x.rs", "/work/repo/y.rs"]);
        assert_eq!(run("echo hi > out.txt")[0].targets, ["/work/repo/out.txt"]);
        assert_eq!(run("echo hi 2>&1")[0].class, Class::Other);
        assert_eq!(classes("rg -n foo src 2>/dev/null"), [Class::Search]);
        assert_eq!(classes("cargo test > /tmp/t.log 2>&1"), [Class::Test]);
        assert_eq!(
            run("python3 -c \"open('f','w').write('x')\"")[0].targets,
            ["?"]
        );
        assert_eq!(
            run("python3 - <<'EOF'\nprint(open('f').read())\nEOF")[0].class,
            Class::Read
        );
        assert_eq!(run("git apply fix.diff")[0].targets, ["?"]);
        assert_eq!(
            run("dd if=/dev/zero of=img bs=1")[0].targets,
            ["/work/repo/img"]
        );
        assert_eq!(run("cmd | tee log.txt")[1].class, Class::Edit);
        let patch = "apply_patch <<'EOF'\n*** Begin Patch\n*** Update File: src/a.rs\n@@\n-x\n+y\n*** End Patch\nEOF";
        let segments = run(patch);
        assert_eq!(segments[0].class, Class::ApplyPatch);
        assert_eq!(segments[0].targets, ["/work/repo/src/a.rs"]);
    }

    #[test]
    fn searches_tests_polls_and_prefixes() {
        assert_eq!(run("rg -n foo src")[0].targets, ["/work/repo/src"]);
        let implicit = &run("rg foo")[0];
        assert!(implicit.implicit_target);
        assert_eq!(classes("cat a | rg foo"), [Class::Read, Class::Other]);
        assert_eq!(classes("grep foo"), [Class::Other]);
        assert_eq!(classes("grep -rn foo"), [Class::Search]);
        assert_eq!(classes("find . -name '*.rs'"), [Class::Search]);
        assert_eq!(
            classes("RUST_LOG=1 timeout 600 cargo nextest run -p x"),
            [Class::Test]
        );
        assert_eq!(run("env A=1 cargo test -p x")[0].key, "cargo test -p x");
        assert_eq!(classes("sleep 5"), [Class::Poll]);
        assert_eq!(classes("npm run test:unit"), [Class::Test]);
        assert_eq!(classes("python3 -m pytest -q"), [Class::Test]);
    }

    #[test]
    fn wrappers_cd_and_substitutions() {
        let segments = run("/bin/bash -lc 'cd crates && cat src/lib.rs'");
        assert_eq!(segments.len(), 1);
        assert_eq!(segments[0].targets, ["/work/repo/crates/src/lib.rs"]);
        let segments = run("cd .. && ls");
        assert_eq!(segments[0].targets, ["/work"]);
        assert_eq!(
            classes("echo $(cat VERSION) && (cd sub; rg x)"),
            [Class::Read, Class::Other, Class::Search]
        );
        assert_eq!(classes("for f in a b; do cat $f; done"), [Class::Read]);
        assert_eq!(
            classes("if test -f x; then make test; fi"),
            [Class::Other, Class::Test]
        );
    }

    #[test]
    fn normalization_is_lexical() {
        assert_eq!(normalize("../x/./y", Path::new("/a/b")), "/a/x/y");
        assert_eq!(normalize("~/x", Path::new("/a")), "~/x");
        assert_eq!(normalize("$HOME/x", Path::new("/a")), "$HOME/x");
        assert_eq!(normalize("*.rs", Path::new("/a")), "/a/*.rs");
        assert_eq!(normalize("?", Path::new("/a")), "?");
    }
}
