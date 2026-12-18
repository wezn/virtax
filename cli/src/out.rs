use std::io::{self, IsTerminal, Write};
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::failure::Failure;
use crate::inert::{InertStream, Kept, inert};
use crate::json::Json;
use crate::shown;

const BOLD: &str = "\x1b[1m";
const RESET: &str = "\x1b[0m";
const ACCENT: &str = "\x1b[35m";
const RED: &str = "\x1b[31m";
const GREEN: &str = "\x1b[32m";
const BLUE: &str = "\x1b[34m";
const YELLOW: &str = "\x1b[33m";
const BAR: &str = "│";
const CUT: char = '…';
const CLEAR: &str = "\x1b[2K";
const PROGRESS_EVERY: Duration = Duration::from_millis(100);

#[derive(Clone, Debug, Default)]
pub enum Shown {
    #[default]
    None,
    One(String),
    Many(Vec<String>),
}

impl From<String> for Shown {
    fn from(value: String) -> Self {
        Self::One(value)
    }
}

impl From<&str> for Shown {
    fn from(value: &str) -> Self {
        Self::One(value.to_owned())
    }
}

impl From<Option<String>> for Shown {
    fn from(value: Option<String>) -> Self {
        value.map_or(Self::None, Self::One)
    }
}

impl From<Vec<String>> for Shown {
    fn from(value: Vec<String>) -> Self {
        Self::Many(value)
    }
}

impl Shown {
    fn absent(&self) -> bool {
        match self {
            Self::None => true,
            Self::One(value) => value.is_empty(),
            Self::Many(entries) => entries.is_empty(),
        }
    }

    fn cell(&self) -> String {
        match self {
            Self::None => String::new(),
            Self::One(value) => inert(value, Kept::Cell).into_owned(),
            Self::Many(entries) => entries
                .iter()
                .map(|entry| inert(entry, Kept::Cell))
                .collect::<Vec<_>>()
                .join(", "),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Table {
    pub headings: Vec<&'static str>,
    pub rows: Vec<Vec<Shown>>,
    pub empty: &'static str,
}

#[derive(Clone, Debug)]
pub struct Item {
    pub fields: Vec<(&'static str, Shown)>,
}

#[derive(Clone, Debug)]
pub enum View {
    Nothing,
    Text(String),
    Item(Item),
    Table(Table),
    Column(Vec<View>),
    Row(Vec<String>),
}

#[derive(Clone, Copy, Debug)]
pub enum Status {
    Doing,
    Done,
    Warning,
}

#[derive(Clone, Copy, Debug)]
enum Width {
    Whole,
    #[cfg(test)]
    Fixed(usize),
    Terminal(Side),
}

#[derive(Clone, Copy, Debug)]
pub enum Side {
    Stdout,
    Stderr,
}

impl Side {
    fn is_terminal(self) -> bool {
        match self {
            Self::Stdout => io::stdout().is_terminal(),
            Self::Stderr => io::stderr().is_terminal(),
        }
    }

    fn write(self, bytes: &[u8]) {
        match self {
            Self::Stdout => write_out(bytes),
            Self::Stderr => {
                let mut stderr = io::stderr().lock();
                let _ = stderr.write_all(bytes).and_then(|()| stderr.flush());
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Terminal {
    Raw,
    Kept,
}

#[derive(Debug)]
enum Passing {
    Raw,
    Inert(InertStream),
}

#[derive(Debug)]
pub struct Passed {
    side: Side,
    passing: Passing,
}

impl Passed {
    pub fn to(side: Side, terminal: Terminal) -> Self {
        let passing = match terminal {
            Terminal::Kept if side.is_terminal() => Passing::Inert(InertStream::default()),
            Terminal::Kept | Terminal::Raw => Passing::Raw,
        };
        Self { side, passing }
    }

    pub fn write(&mut self, bytes: &[u8]) {
        match &mut self.passing {
            Passing::Raw => self.side.write(bytes),
            Passing::Inert(stream) => self.side.write(&stream.feed(bytes)),
        }
    }
}

impl Drop for Passed {
    fn drop(&mut self) {
        if let Passing::Inert(stream) = &mut self.passing {
            let rest = stream.end();
            if !rest.is_empty() {
                self.side.write(&rest);
            }
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Stream {
    styled: bool,
    width: Width,
}

impl Stream {
    fn of(side: Side) -> Self {
        let terminal = side.is_terminal();
        let colour = std::env::var_os("NO_COLOR").is_none_or(|value| value.is_empty());
        let styled = terminal && colour;
        Self {
            styled,
            width: if styled {
                Width::Terminal(side)
            } else {
                Width::Whole
            },
        }
    }

    #[cfg(test)]
    pub fn plain() -> Self {
        Self {
            styled: false,
            width: Width::Whole,
        }
    }

    #[cfg(test)]
    pub fn styled(width: usize) -> Self {
        Self {
            styled: true,
            width: Width::Fixed(width),
        }
    }

    fn width(&self) -> Option<usize> {
        match self.width {
            Width::Whole => None,
            #[cfg(test)]
            Width::Fixed(width) => Some(width),
            Width::Terminal(side) => {
                let size = match side {
                    Side::Stdout => terminal_size::terminal_size_of(io::stdout()),
                    Side::Stderr => terminal_size::terminal_size_of(io::stderr()),
                };
                Some(size.map_or(80, |(terminal_size::Width(columns), _)| {
                    usize::from(columns)
                }))
            }
        }
    }

    fn style(&self, codes: &[&str], text: &str) -> String {
        if self.styled && !text.is_empty() {
            format!("{}{text}{RESET}", codes.concat())
        } else {
            text.to_owned()
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Out {
    pub json: bool,
    stdout: Stream,
    stderr: Stream,
}

impl Out {
    pub fn new(json: bool) -> Self {
        Self {
            json,
            stdout: Stream::of(Side::Stdout),
            stderr: Stream::of(Side::Stderr),
        }
    }

    pub fn stderr_is_terminal(&self) -> bool {
        self.stderr.styled
    }

    pub fn answer(&self, json: impl Into<Json>, view: View) {
        let text = if self.json {
            let mut text = serde_json::to_string_pretty(&json.into().value()).unwrap_or_default();
            text.push('\n');
            text
        } else {
            render(&view, self.stdout)
        };
        write_out(text.as_bytes());
    }

    pub fn item(&self, json: impl Into<Json>, view: View) {
        let text = if self.json {
            let mut text = serde_json::to_string(&json.into().value()).unwrap_or_default();
            text.push('\n');
            text
        } else {
            render(&view, self.stdout)
        };
        write_out(text.as_bytes());
    }

    pub fn status(&self, status: Status, message: &str) {
        let line = status_line(status, message, self.stderr);
        let _ = io::stderr().lock().write_all(line.as_bytes());
    }

    pub fn progress(&self) -> Progress {
        Progress {
            shown: self.stderr.styled,
            stream: self.stderr,
            written: None,
        }
    }

    pub fn problem(&self, failure: &Failure) {
        let text = if self.json {
            serde_json::to_string(&failure.json()).unwrap_or_default() + "\n"
        } else {
            problem(failure, self.stderr)
        };
        let _ = io::stderr().lock().write_all(text.as_bytes());
    }
}

pub fn write_out(bytes: &[u8]) {
    let mut stdout = io::stdout().lock();
    let written = stdout.write_all(bytes).and_then(|()| stdout.flush());
    if written.is_err_and(|error| error.kind() == io::ErrorKind::BrokenPipe) {
        std::process::exit(0);
    }
}

pub fn status_line(status: Status, message: &str, stream: Stream) -> String {
    let lead = match status {
        Status::Doing => stream.style(&[BLUE], BAR) + " ",
        Status::Done => stream.style(&[GREEN], BAR) + " ",
        Status::Warning => stream.style(&[YELLOW, BOLD], "warning:") + " ",
    };
    format!("{lead}{}\n", inert(message, Kept::Line))
}

pub fn problem(failure: &Failure, stream: Stream) -> String {
    let mut text = format!(
        "{} {}\n",
        stream.style(&[RED, BOLD], "error:"),
        inert(&failure.reason, Kept::Line)
    );
    for (name, value) in &failure.details {
        if let Some(value) = detail(name, value).filter(|shown| *shown != failure.reason) {
            text.push_str(&format!("  {name}: {}\n", inert(&value, Kept::Line)));
        }
    }
    text
}

fn whole(value: &Value) -> Option<u64> {
    match value {
        Value::Number(number) => number.as_u64(),
        Value::String(digits) => digits.parse().ok(),
        _ => None,
    }
}

fn detail(name: &str, value: &Value) -> Option<String> {
    match (name, value) {
        (_, Value::Null) => None,
        ("size" | "memory", value) if whole(value).is_some() => whole(value).map(shown::bytes),
        ("cpus", value) if whole(value).is_some() => whole(value).map(shown::processors),
        (_, Value::String(value)) => Some(value.clone()),
        (_, Value::Bool(value)) => Some(if *value { "yes" } else { "no" }.to_owned()),
        (_, Value::Array(entries)) => Some(
            entries
                .iter()
                .filter_map(|entry| detail(name, entry))
                .collect::<Vec<_>>()
                .join(", "),
        ),
        (_, Value::Object(fields)) => match (fields.get("store"), fields.get("name")) {
            (Some(Value::String(store)), Some(Value::String(secret))) if fields.len() == 2 => {
                Some(format!("{store}/{secret}"))
            }
            _ => Some(
                fields
                    .iter()
                    .filter_map(|(inner, value)| {
                        let shown = detail(inner, value)?;
                        Some(match inner.as_str() {
                            "cpus" | "memory" | "size" => shown,
                            _ => format!("{inner} {shown}"),
                        })
                    })
                    .collect::<Vec<_>>()
                    .join(", "),
            ),
        },
        (_, other) => Some(other.to_string()),
    }
}

pub struct Progress {
    shown: bool,
    stream: Stream,
    written: Option<Instant>,
}

impl Progress {
    pub fn moved(&mut self, bytes: u64, total: Option<u64>) {
        if !self.shown {
            return;
        }
        let now = Instant::now();
        let finished = total.is_some_and(|total| bytes >= total);
        if !finished
            && self
                .written
                .is_some_and(|written| now.duration_since(written) < PROGRESS_EVERY)
        {
            return;
        }
        self.written = Some(now);
        let line = progress_line(bytes, total, self.stream);
        let mut stderr = io::stderr().lock();
        let _ = write!(stderr, "\r{CLEAR}{line}");
        let _ = stderr.flush();
    }

    pub fn done(self) {}
}

impl Drop for Progress {
    fn drop(&mut self) {
        if self.shown && self.written.is_some() {
            let mut stderr = io::stderr().lock();
            let _ = write!(stderr, "\r{CLEAR}");
            let _ = stderr.flush();
        }
    }
}

pub fn progress_line(bytes: u64, total: Option<u64>, stream: Stream) -> String {
    let moved = match total {
        Some(total) => format!("{} of {}", shown::bytes(bytes), shown::bytes(total)),
        None => shown::bytes(bytes),
    };
    format!("{} {moved}", stream.style(&[BLUE], BAR))
}

pub fn render(view: &View, stream: Stream) -> String {
    match view {
        View::Nothing => String::new(),
        View::Text(text) => format!("{}\n", inert(text, Kept::Text)),
        View::Row(cells) => format!(
            "{}\n",
            cells
                .iter()
                .map(|cell| inert(cell, Kept::Cell))
                .collect::<Vec<_>>()
                .join("  ")
        ),
        View::Column(children) => children.iter().map(|child| render(child, stream)).collect(),
        View::Item(item) => render_item(item, stream),
        View::Table(table) => render_table(table, stream),
    }
}

fn render_item(item: &Item, stream: Stream) -> String {
    let present: Vec<&(&str, Shown)> = item
        .fields
        .iter()
        .filter(|(_, value)| !value.absent())
        .collect();
    let widest = present
        .iter()
        .map(|(name, _)| name.chars().count())
        .max()
        .unwrap_or(0);
    let mut text = String::new();
    for (place, (name, value)) in present.iter().enumerate() {
        let pad = " ".repeat(widest - name.chars().count());
        let label = stream.style(&[BOLD], name);
        let entries = match value {
            Shown::Many(entries) => entries
                .iter()
                .map(|entry| inert(entry, Kept::Cell).into_owned())
                .collect(),
            other => vec![other.cell()],
        };
        let indent = " ".repeat(widest + 2);
        for (line, entry) in entries.iter().enumerate() {
            let entry = if place == 0 {
                stream.style(&[ACCENT], entry)
            } else {
                entry.clone()
            };
            if line == 0 {
                text.push_str(&format!("{pad}{label}: {entry}\n"));
            } else {
                text.push_str(&format!("{indent}{entry}\n"));
            }
        }
    }
    text.push('\n');
    text
}

fn render_table(table: &Table, stream: Stream) -> String {
    if table.rows.is_empty() {
        return format!("{}\n", table.empty);
    }
    let mut cells: Vec<Vec<String>> = table
        .rows
        .iter()
        .map(|row| row.iter().map(Shown::cell).collect())
        .collect();
    let headings: Vec<String> = table
        .headings
        .iter()
        .map(|heading| heading.to_uppercase())
        .collect();
    let floor: Vec<usize> = headings
        .iter()
        .map(|heading| heading.chars().count())
        .collect();
    let mut widths: Vec<usize> = floor.clone();
    for row in &cells {
        for (column, cell) in row.iter().enumerate() {
            if let Some(width) = widths.get_mut(column) {
                *width = (*width).max(cell.chars().count());
            }
        }
    }
    if let Some(limit) = stream.width() {
        fit(&mut widths, &floor, limit);
        for row in &mut cells {
            for (column, cell) in row.iter_mut().enumerate().skip(1) {
                if let Some(&width) = widths.get(column) {
                    *cell = cut(cell, width);
                }
            }
        }
    }
    let last = widths.len().saturating_sub(1);
    let line = |values: Vec<String>, styles: &dyn Fn(usize, &str) -> String| -> String {
        let mut text = String::new();
        let filled = values
            .iter()
            .rposition(|value| !value.is_empty())
            .unwrap_or(0)
            .min(last);
        for (column, value) in values.iter().enumerate().take(filled + 1) {
            let width = widths.get(column).copied().unwrap_or(0);
            text.push_str(&styles(column, value));
            if column < filled {
                text.push_str(&" ".repeat(width.saturating_sub(value.chars().count()) + 2));
            }
        }
        text.push('\n');
        text
    };
    let mut text = line(headings, &|_, value| stream.style(&[BOLD], value));
    for row in cells {
        text.push_str(&line(row, &|column, value| {
            if column == 0 {
                stream.style(&[ACCENT], value)
            } else {
                value.to_owned()
            }
        }));
    }
    text
}

fn fit(widths: &mut [usize], floor: &[usize], limit: usize) {
    let total =
        |widths: &[usize]| widths.iter().sum::<usize>() + 2 * widths.len().saturating_sub(1);
    while total(widths) > limit {
        let giving = |column: usize, width: usize| width > floor.get(column).copied().unwrap_or(0);
        let Some(widest) = widths
            .iter()
            .enumerate()
            .skip(1)
            .filter(|(column, width)| giving(*column, **width))
            .map(|(_, width)| *width)
            .max()
        else {
            break;
        };
        for (column, width) in widths.iter_mut().enumerate().skip(1) {
            if *width == widest && giving(column, *width) {
                *width -= 1;
            }
        }
    }
}

fn cut(cell: &str, width: usize) -> String {
    if cell.chars().count() <= width {
        return cell.to_owned();
    }
    let mut kept: String = cell.chars().take(width.saturating_sub(1)).collect();
    kept.push(CUT);
    kept
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::failure::Class;

    fn table() -> Table {
        Table {
            headings: vec!["ID", "Name", "State"],
            rows: vec![
                vec!["m-1".into(), "web".into(), "running".into()],
                vec!["m-22".into(), Shown::None, "stopped".into()],
            ],
            empty: "No machines.",
        }
    }

    #[test]
    fn a_plain_table_is_whole_and_aligned() {
        let text = render(&View::Table(table()), Stream::plain());
        assert_eq!(
            text,
            "ID    NAME  STATE\nm-1   web   running\nm-22        stopped\n"
        );
    }

    #[test]
    fn an_empty_table_is_its_empty_words() {
        let mut empty = table();
        empty.rows.clear();
        assert_eq!(
            render(&View::Table(empty), Stream::styled(80)),
            "No machines.\n"
        );
    }

    #[test]
    fn a_styled_table_has_bold_headings_and_an_accented_first_column() {
        let text = render(&View::Table(table()), Stream::styled(80));
        let first = text.lines().next().unwrap();
        assert!(first.starts_with("\x1b[1mID\x1b[0m    \x1b[1mNAME"));
        assert!(text.contains("\x1b[35mm-22\x1b[0m        stopped"));
        assert!(!text.lines().any(|line| line.ends_with(' ')));
    }

    #[test]
    fn the_widest_columns_give_up_characters_all_at_once() {
        let wide = Table {
            headings: vec!["ID", "A", "B"],
            rows: vec![vec![
                "machine-1".into(),
                "aaaaaaaaaa".into(),
                "bbbbbbbbbb".into(),
            ]],
            empty: "",
        };
        let text = render(&View::Table(wide), Stream::plain());
        assert_eq!(
            text.lines().nth(1).unwrap(),
            "machine-1  aaaaaaaaaa  bbbbbbbbbb"
        );
        let fitted = render(
            &View::Table(Table {
                headings: vec!["ID", "A", "B"],
                rows: vec![vec![
                    "machine-1".into(),
                    "aaaaaaaaaa".into(),
                    "bbbbbbbbbb".into(),
                ]],
                empty: "",
            }),
            Stream {
                styled: false,
                width: Width::Fixed(27),
            },
        );
        assert_eq!(
            fitted.lines().nth(1).unwrap(),
            "machine-1  aaaaaa…  bbbbbb…"
        );
    }

    #[test]
    fn a_column_is_never_narrower_than_its_heading_and_the_first_is_never_cut() {
        let wide = Table {
            headings: vec!["Machine", "State"],
            rows: vec![vec!["m-0123456789".into(), "running".into()]],
            empty: "",
        };
        let text = render(
            &View::Table(wide),
            Stream {
                styled: false,
                width: Width::Fixed(10),
            },
        );
        assert_eq!(text, "MACHINE       STATE\nm-0123456789  runn…\n");
    }

    #[test]
    fn a_column_at_its_heading_keeps_its_width_beside_a_wider_one() {
        let mut widths = vec![2, 10, 10];
        fit(&mut widths, &[2, 10, 4], 20);
        assert_eq!(widths, [2, 10, 4]);
    }

    #[test]
    fn a_list_in_a_cell_is_joined() {
        let listed = Table {
            headings: vec!["ID", "Tags"],
            rows: vec![vec![
                "d-1".into(),
                vec!["a".to_owned(), "b".to_owned()].into(),
            ]],
            empty: "",
        };
        assert_eq!(
            render(&View::Table(listed), Stream::plain()),
            "ID   TAGS\nd-1  a, b\n"
        );
    }

    #[test]
    fn an_item_aligns_its_colons_and_leaves_out_what_is_absent() {
        let item = Item {
            fields: vec![
                ("ID", "m-1".into()),
                ("Name", Shown::None),
                ("Labels", vec!["a=1".to_owned(), "b=2".to_owned()].into()),
                ("Tags", Shown::Many(Vec::new())),
                ("When it ends", "2026-11-30 14:03:12Z".into()),
            ],
        };
        assert_eq!(
            render(&View::Item(item.clone()), Stream::plain()),
            "          ID: m-1\n      Labels: a=1\n              b=2\nWhen it ends: 2026-11-30 14:03:12Z\n\n"
        );
        let styled = render(&View::Item(item), Stream::styled(20));
        assert!(styled.starts_with("          \x1b[1mID\x1b[0m: \x1b[35mm-1\x1b[0m\n"));
        assert!(styled.contains("When it ends\x1b[0m: 2026-11-30 14:03:12Z\n"));
    }

    #[test]
    fn a_row_ends_at_its_last_value_and_keeps_that_value_whole() {
        let table = Table {
            headings: vec!["ID", "NAME", "NOTE"],
            rows: vec![
                vec!["a".into(), "one".into(), Shown::None],
                vec!["b".into(), Shown::None, Shown::None],
                vec!["c".into(), "three".into(), "ends in spaces  ".into()],
            ],
            empty: "None.",
        };
        assert_eq!(
            render(&View::Table(table), Stream::plain()),
            "ID  NAME   NOTE\na   one\nb\nc   three  ends in spaces  \n"
        );
    }

    #[test]
    fn rows_columns_and_text() {
        let view = View::Column(vec![
            View::Text("Started.".into()),
            View::Row(vec!["a".into(), "b".into()]),
            View::Nothing,
        ]);
        assert_eq!(render(&view, Stream::styled(80)), "Started.\na  b\n");
    }

    #[test]
    fn a_problem_is_its_reason_then_its_details() {
        let failure = Failure::new(Class::Forbidden, "the session has ended")
            .detail("api", "api.example.com")
            .detail("blocks", serde_json::json!(["a", "b"]));
        assert_eq!(
            problem(&failure, Stream::plain()),
            "error: the session has ended\n  api: api.example.com\n  blocks: a, b\n"
        );
        assert!(
            problem(&failure, Stream::styled(80)).starts_with("\x1b[31m\x1b[1merror:\x1b[0m the")
        );
        assert_eq!(
            failure.json(),
            serde_json::json!({"failure": "forbidden", "reason": "the session has ended", "api": "api.example.com", "blocks": ["a", "b"]})
        );
    }

    #[test]
    fn status_lines() {
        assert_eq!(
            status_line(Status::Doing, "waiting", Stream::plain()),
            "│ waiting\n"
        );
        assert_eq!(
            status_line(Status::Done, "done", Stream::styled(80)),
            "\x1b[32m│\x1b[0m done\n"
        );
        assert_eq!(
            status_line(Status::Warning, "careful", Stream::styled(80)),
            "\x1b[33m\x1b[1mwarning:\x1b[0m careful\n"
        );
    }

    #[test]
    fn progress_says_how_much_of_how_much() {
        assert_eq!(
            progress_line(3 << 29, Some(4 << 30), Stream::plain()),
            "│ 1.5 GiB of 4 GiB"
        );
        assert_eq!(progress_line(512, None, Stream::plain()), "│ 512 B");
    }

    #[test]
    fn a_failure_shows_its_fields_as_words() {
        let failure = Failure::invalid("the machine cannot grow past its most")
            .detail(
                "most",
                serde_json::json!({"cpus": 1, "memory": 1_073_741_824_u64}),
            )
            .detail("size", serde_json::json!(42_949_672_960_u64))
            .detail(
                "secret",
                serde_json::json!({"store": "sto_s1", "name": "password"}),
            )
            .detail("port", serde_json::json!(8080))
            .detail("phase", "hibernated");
        assert_eq!(
            problem(&failure, Stream::plain()),
            "error: the machine cannot grow past its most\n  most: 1 processor, 1 GiB\n  size: 40 GiB\n  secret: sto_s1/password\n  port: 8080\n  phase: hibernated\n"
        );
        let more = Failure::invalid("over").detail(
            "most",
            serde_json::json!({"cpus": 4, "memory": "2147483648"}),
        );
        assert_eq!(
            problem(&more, Stream::plain()),
            "error: over\n  most: 4 processors, 2 GiB\n"
        );
        assert_eq!(
            failure.json()["most"],
            serde_json::json!({"cpus": 1, "memory": 1_073_741_824_u64})
        );
    }

    #[test]
    fn a_detail_that_says_what_the_reason_says_is_left_out() {
        let reason = "changing a running machine's processors and memory is not built yet";
        let failure = Failure::new(Class::Unavailable, reason).detail("what", reason);
        assert_eq!(
            problem(&failure, Stream::plain()),
            format!("error: {reason}\n")
        );
        assert_eq!(failure.json()["what"], reason);
        let other = Failure::new(Class::Unavailable, reason).detail("machine", "mch_1");
        assert_eq!(
            problem(&other, Stream::plain()),
            format!("error: {reason}\n  machine: mch_1\n")
        );
    }
}
