//! The stack frames of the host module's functions, read from its
//! disassembly (objdump or llvm-objdump, `-d --no-show-raw-insn`). The
//! module's build reads them from every module it makes and fails on a frame
//! larger than the kernels' own mark, and on a function whose frame cannot be
//! read: a fault may run the module deep in a system call's own stack, and
//! its Zig part is compiled where no `-Wframe-larger-than` reaches.

/// The largest frame a function of the module may have, in bytes: the
/// kernels' own CONFIG_FRAME_WARN. A frame of exactly this size passes.
pub const MOST_FRAME: u64 = 1024;

/// What the frames of one module come to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frames {
    /// How many functions were read.
    pub functions: usize,
    /// Each function that takes stack of its own, with how much at most: every
    /// move of the stack pointer down anywhere in its body added up (`sub`, a
    /// negative `add`, `lea -N(%rsp)`, an alignment), plus 8 bytes for each
    /// push in its body. A part named NAME.cold is counted with NAME.
    pub taken: Vec<(String, u64)>,
    /// How many of those move the stack pointer down themselves, not only
    /// push.
    pub moving: usize,
}

impl Frames {
    /// The functions whose frame is larger than [`MOST_FRAME`], largest first.
    pub fn larger(&self) -> Vec<(String, u64)> {
        let mut larger: Vec<(String, u64)> = self
            .taken
            .iter()
            .filter(|(_, bytes)| *bytes > MOST_FRAME)
            .cloned()
            .collect();
        larger.sort_by_key(|(_, bytes)| std::cmp::Reverse(*bytes));
        larger
    }

    /// The largest frame read, if any function takes stack.
    pub fn largest(&self) -> Option<&(String, u64)> {
        self.taken.iter().max_by_key(|(_, bytes)| *bytes)
    }
}

/// A function whose frame cannot be read: it moves the stack pointer by an
/// amount the disassembly does not say (a register, `enter`, a stack probe),
/// or no function was found at all.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unreadable(pub String);

impl std::fmt::Display for Unreadable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Calls that move the stack by an amount only known when they run.
const PROBES: [&str; 4] = [
    "__chkstk",
    "___chkstk_ms",
    "__probestack",
    "__rust_probestack",
];

/// One function as it is read: its name, every move of its stack pointer
/// down added up, its pushes, and a push not yet known to be undone by the
/// very next instruction (`push $imm; pop %reg` loads a constant and leaves
/// the stack where it was).
struct Reading {
    name: String,
    moved: u64,
    pushes: u64,
    pending: bool,
    kept: Option<Kept>,
}

/// The stack pointer gcc keeps in a register before it aligns the stack (its
/// dynamic realignment pointer): `lea N(%rsp),REG`, REG one of %r8 to %r15.
/// `lea M(REG),%rsp` then puts the stack pointer back, and is read as moving
/// nothing only when it lands at or above where the pointer was kept (M at
/// least -N) and REG still holds it: pushed and popped again, or not written
/// since. Any other write to REG while it is not pushed forgets it.
struct Kept {
    register: String,
    above: i64,
    pushed: bool,
}

/// What an instruction does with the kept register.
enum Touch {
    Restores(i64),
    Pushes,
    Pops,
    Writes,
    Leaves,
}

impl Kept {
    fn touch(&self, instruction: &str) -> Touch {
        let register = format!("%{}", self.register);
        if let Some(lands) = instruction
            .strip_prefix("leaq")
            .or_else(|| instruction.strip_prefix("lea"))
            .and_then(|operands| operands.strip_suffix(",%rsp"))
            .and_then(|source| source.strip_suffix(&format!("({register})")))
            .and_then(displacement)
        {
            return Touch::Restores(lands);
        }
        let mnemonic: String = instruction
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric())
            .collect();
        let operands = &instruction[mnemonic.len()..];
        let last = operands.rsplit(',').next().unwrap_or("");
        let written = last == register
            || ["d", "w", "b"]
                .iter()
                .any(|part| last == format!("{register}{part}"));
        match mnemonic.trim_end_matches('q') {
            "push" if last == register => Touch::Pushes,
            "pop" if last == register => Touch::Pops,
            "push" | "cmp" | "test" | "bt" => Touch::Leaves,
            _ if written => Touch::Writes,
            _ => Touch::Leaves,
        }
    }
}

/// The function a part belongs to: NAME for NAME.cold or NAME.cold.N (gcc's
/// cold parts), which runs on NAME's frame; any other name is its own.
fn whole_name(name: &str) -> &str {
    if let Some(base) = name.strip_suffix(".cold") {
        return base;
    }
    match name.rsplit_once(".cold.") {
        Some((base, number))
            if !number.is_empty() && number.chars().all(|c| c.is_ascii_digit()) =>
        {
            base
        }
        _ => name,
    }
}

/// What each function holds, its parts added up: moves down, and pushes.
type Holding = std::collections::BTreeMap<String, (u64, u64)>;

fn keep(done: Reading, holding: &mut Holding) {
    let pushes = done.pushes + u64::from(done.pending);
    let held = holding
        .entry(whole_name(&done.name).to_owned())
        .or_default();
    held.0 = held.0.saturating_add(done.moved);
    held.1 += pushes;
}

/// Reads every function of a disassembly.
pub fn read(disassembly: &str) -> Result<Frames, Unreadable> {
    let arm64 = disassembly
        .lines()
        .any(|line| line.contains("file format") && line.contains("aarch64"));
    let mut functions = 0;
    let mut holding = Holding::new();
    let mut current: Option<Reading> = None;
    for line in disassembly.lines() {
        if let Some(name) = line
            .strip_suffix(">:")
            .and_then(|head| head.split_once(" <"))
            .map(|(_, name)| name)
        {
            if let Some(done) = current.take() {
                keep(done, &mut holding);
            }
            functions += 1;
            current = Some(Reading {
                name: name.to_owned(),
                moved: 0,
                pushes: 0,
                pending: false,
                kept: None,
            });
            continue;
        }
        let Some(reading) = current.as_mut() else {
            continue;
        };
        // An instruction line is `  1d:\tsub    $0x20,%rsp` (objdump) or
        // `  1d:  \tsubq\t$0x20, %rsp  # imm = 0x20` (llvm-objdump): the text
        // after the address, comments dropped, spaces dropped.
        let Some((address, rest)) = line.split_once(':') else {
            continue;
        };
        let address = address.trim();
        if address.is_empty() || !address.chars().all(|c| c.is_ascii_hexdigit()) {
            continue;
        }
        if arm64 {
            let bytes = arm64_stack_move(rest).ok_or_else(|| {
                Unreadable(format!(
                    "{} moves the stack pointer by an amount that cannot be read: {}",
                    reading.name,
                    rest.trim()
                ))
            })?;
            reading.moved = reading.moved.saturating_add(bytes);
            continue;
        }
        let instruction: String = rest
            .split('#')
            .next()
            .unwrap_or("")
            .split_whitespace()
            .collect();
        if reading.pending {
            reading.pending = false;
            if instruction.starts_with("pop") {
                continue;
            }
            reading.pushes += 1;
        }
        if let Some((register, above)) = kept_in(&instruction) {
            reading.kept = Some(Kept {
                register: register.to_owned(),
                above,
                pushed: false,
            });
            continue;
        }
        if let Some(kept) = reading.kept.as_mut() {
            match kept.touch(&instruction) {
                Touch::Restores(lands) if !kept.pushed && lands >= -kept.above => continue,
                Touch::Restores(_) | Touch::Leaves => {}
                Touch::Pushes => kept.pushed = true,
                Touch::Pops => kept.pushed = false,
                Touch::Writes if kept.pushed => {}
                Touch::Writes => reading.kept = None,
            }
        }
        match stack_move(&instruction) {
            Move::Down(bytes) => reading.moved = reading.moved.saturating_add(bytes),
            Move::Push => reading.pending = true,
            Move::None => {}
            Move::Unknown => {
                return Err(Unreadable(format!(
                    "{} moves the stack pointer by an amount that cannot be read: {}",
                    reading.name,
                    rest.trim()
                )));
            }
        }
    }
    if let Some(done) = current.take() {
        keep(done, &mut holding);
    }
    if functions == 0 {
        return Err(Unreadable(
            "no function was read: the disassembly is not in a form this build knows".into(),
        ));
    }
    let moving = holding.values().filter(|(moved, _)| *moved > 0).count();
    // The module always has functions that take a frame (36 in December
    // 2026): reading none is a disassembly in another form (Intel syntax),
    // whose frames would all go unseen.
    if moving == 0 {
        return Err(Unreadable(format!(
            "{functions} functions were read and none moves the stack pointer: the disassembly is not in the form this build reads (AT&T syntax on x86 or AArch64)"
        )));
    }
    let taken = holding
        .into_iter()
        .map(|(name, (moved, pushes))| (name, moved.saturating_add(8 * pushes)))
        .filter(|(_, bytes)| *bytes > 0)
        .collect();
    Ok(Frames {
        functions,
        taken,
        moving,
    })
}

/// AArch64 has no push instruction. A prologue either subtracts from SP or
/// writes it back in a pre-indexed store. Count post-indexed writeback too.
/// Reject dynamic adjustments even when a fixed-size frame precedes them.
fn arm64_stack_move(line: &str) -> Option<u64> {
    let mut words = line.split("//").next()?.split_whitespace();
    let Some(op) = words.next() else {
        return Some(0);
    };
    let args = words.collect::<String>();
    let immediate = |text: &str| {
        let value = text.strip_prefix('#')?;
        let (negative, value) = value
            .strip_prefix('-')
            .map_or((false, value), |v| (true, v));
        let number: i64 = match value.strip_prefix("0x") {
            Some(hex) => i64::from_str_radix(hex, 16).ok()?,
            None => value.parse().ok()?,
        };
        Some(if negative { -number } else { number })
    };
    if let Some(rest) = args.strip_prefix("sp,") {
        if matches!(op, "cmp" | "cmn" | "tst") || (op == "mov" && rest == "x29") {
            return Some(0);
        }
        let value = rest.strip_prefix("sp,")?;
        let (value, scale) = match value.split_once(',') {
            Some((value, "lsl#12" | "lsl#0xc")) => (value, 4096),
            Some(_) => return None,
            None => (value, 1),
        };
        let count = immediate(value)?.checked_mul(scale)?;
        return match op {
            "sub" => Some(count.max(0).unsigned_abs()),
            "add" => Some(count.min(0).unsigned_abs()),
            _ => None,
        };
    }
    if args.starts_with("wsp,") {
        return None;
    }
    if let Some((_, offset)) = args.split_once("[sp,")
        && let Some(offset) = offset.strip_suffix("]!")
    {
        return Some(immediate(offset)?.min(0).unsigned_abs());
    }
    if let Some((_, offset)) = args.split_once("[sp],") {
        return Some(immediate(offset)?.min(0).unsigned_abs());
    }
    Some(0)
}

enum Move {
    Down(u64),
    Push,
    None,
    Unknown,
}

/// How one instruction, its spaces dropped, moves the stack pointer.
fn stack_move(instruction: &str) -> Move {
    let mnemonic: String = instruction
        .chars()
        .take_while(|c| c.is_ascii_alphanumeric())
        .collect();
    let operands = &instruction[mnemonic.len()..];
    if mnemonic == "enter" || mnemonic == "enterq" {
        return Move::Unknown;
    }
    if mnemonic.starts_with("push") {
        return Move::Push;
    }
    if mnemonic.starts_with("call")
        && PROBES
            .iter()
            .any(|probe| operands.contains(&format!("<{probe}")))
    {
        return Move::Unknown;
    }
    let Some(source) = operands.strip_suffix(",%rsp") else {
        return Move::None;
    };
    // A compare or a test reads the stack pointer and leaves it.
    if ["cmp", "test"]
        .iter()
        .any(|reads| mnemonic.starts_with(reads))
    {
        return Move::None;
    }
    match mnemonic.trim_end_matches('q') {
        "sub" => match immediate(source) {
            Some(value) if value >= 0 => Move::Down(value.unsigned_abs()),
            Some(_) => Move::None,
            None => Move::Unknown,
        },
        "add" => match immediate(source) {
            Some(value) if value < 0 => Move::Down(value.unsigned_abs()),
            Some(_) => Move::None,
            None => Move::Unknown,
        },
        "and" => match immediate(source) {
            // Aligning the stack down moves it by less than the alignment.
            Some(value) if value < 0 => Move::Down(value.unsigned_abs()),
            _ => Move::Unknown,
        },
        "lea" => match source.strip_suffix("(%rsp)").map(displacement) {
            Some(Some(value)) if value < 0 => Move::Down(value.unsigned_abs()),
            Some(Some(_)) => Move::None,
            Some(None) => Move::Unknown,
            // Back to where the frame pointer says: the epilogue.
            None if source.ends_with("(%rbp)") => Move::None,
            None => Move::Unknown,
        },
        "mov" if source == "%rbp" => Move::None,
        _ => Move::Unknown,
    }
}

/// The register, %r8 to %r15, and the N of `lea N(%rsp),REG`, its spaces
/// dropped: the stack pointer kept above where it was by N.
fn kept_in(instruction: &str) -> Option<(&str, i64)> {
    let operands = instruction
        .strip_prefix("leaq")
        .or_else(|| instruction.strip_prefix("lea"))?;
    let (source, register) = operands.split_once(",%")?;
    let above = displacement(source.strip_suffix("(%rsp)")?)?;
    ["r8", "r9", "r10", "r11", "r12", "r13", "r14", "r15"]
        .contains(&register)
        .then_some((register, above))
}

/// `$0x20`, `$-0x10` or a 64-bit two's complement such as `$0xfffffffffffffff0`.
fn immediate(source: &str) -> Option<i64> {
    displacement(source.strip_prefix('$')?)
}

fn displacement(text: &str) -> Option<i64> {
    let (negative, hex) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let value = u64::from_str_radix(hex.strip_prefix("0x")?, 16).ok()?;
    let signed = value.cast_signed();
    Some(if negative { -signed } else { signed })
}

/// Known limit: a symbol in the middle of a function is read as a function
/// of its own, so two halves of one frame are judged apart; a NAME.cold part
/// is the one kind of part counted with its function.
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aarch64_counts_sp_writeback_and_subtraction() {
        let text = "module: file format elf64-littleaarch64
0000 <large>:
  0: stp x29, x30, [sp, #-32]!
  4: sub sp, sp, #0x400 // 1024
  8: add sp, sp, #1024
  c: ldp x29, x30, [sp], #32
0010 <small>:
 10: str x29, [sp, #-0x10]!
 14: str x30, [sp, #8]
 18: ldr x29, [sp], #16";
        let frames = read(text).unwrap();
        assert_eq!(frames.larger(), vec![("large".to_owned(), 1056)]);
        assert_eq!(frames.taken[1].1, 16);
        assert_eq!(arm64_stack_move("sub sp, sp, #1, lsl #12"), Some(4096));
        assert_eq!(arm64_stack_move("sub sp, sp, x3"), None);
        assert_eq!(arm64_stack_move("mov sp, x9"), None);
        assert!(read(&text.replace("sub sp, sp, #0x400", "sub sp, sp, x1")).is_err());
    }

    fn frames_of(text: &str) -> Result<Frames, Unreadable> {
        read(text)
    }

    #[test]
    fn a_frame_taken_after_an_early_branch_is_read() {
        let text = "\
0000000000000010 <late>:
  10:\tcall   15 <late+0x5>
  15:\ttest   %rdi,%rdi
  18:\tje     40 <late+0x30>
  1a:\tpush   %rbp
  1b:\tsub    $0x1008,%rsp
  22:\tadd    $0x1008,%rsp
  29:\tpop    %rbp
  2a:\tret
";
        let frames = frames_of(text).unwrap();
        assert_eq!(frames.taken, vec![("late".to_owned(), 0x1008 + 8)]);
        assert_eq!(frames.larger(), vec![("late".to_owned(), 4112)]);
    }

    #[test]
    fn llvm_objdump_forms_negative_adds_and_lea_are_read() {
        let text = "\
0000000000000010 <a>:
      10:      \tpushq\t%rbp
      11:      \tsubq\t$0x20, %rsp           # imm = 0x20
0000000000000040 <b>:
      40:      \taddq\t$-0x500, %rsp
0000000000000060 <c>:
      60:      \tleaq\t-0x600(%rsp), %rsp
      68:      \tleaq\t-0x10(%rbp), %rsp
0000000000000080 <d>:
      80:      \tadd    $0xfffffffffffffb00,%rsp
";
        let frames = frames_of(text).unwrap();
        assert_eq!(frames.functions, 4);
        assert_eq!(
            frames.taken,
            vec![
                ("a".to_owned(), 0x28),
                ("b".to_owned(), 0x500),
                ("c".to_owned(), 0x600),
                ("d".to_owned(), 0x500)
            ]
        );
        assert_eq!(
            frames.larger(),
            vec![
                ("c".to_owned(), 0x600),
                ("b".to_owned(), 0x500),
                ("d".to_owned(), 0x500)
            ]
        );
    }

    #[test]
    fn a_stack_realigned_through_a_kept_pointer_is_read() {
        let text = "\
000000000000d0f0 <virtax_control_ioctl>:
    d0f5:\tlea    0x8(%rsp),%r10
    d0fa:\tand    $0xfffffffffffffff0,%rsp
    d0fe:\tpush   -0x8(%r10)
    d102:\tpush   %rbp
    d114:\tsub    $0x100,%rsp
    d2e5:\tpop    %r10
    d2f0:\tlea    -0x8(%r10),%rsp
    d2f4:\tret
0000000000000040 <other>:
      40:\tlea    -0x8(%r10),%rsp
";
        let error = frames_of(text).unwrap_err();
        assert!(error.to_string().contains("other moves the stack pointer"));
        let frames = frames_of(text.split("0000000000000040").next().unwrap()).unwrap();
        assert_eq!(
            frames.taken,
            vec![("virtax_control_ioctl".to_owned(), 0x10 + 0x100 + 16)]
        );
    }

    #[test]
    fn a_restore_below_the_kept_point_is_refused() {
        let text = "\
0000000000000010 <a>:
      10:\tlea    0x8(%rsp),%r10
      14:\tand    $0xfffffffffffffff0,%rsp
      18:\tlea    -0x2008(%r10),%rsp
";
        let error = frames_of(text).unwrap_err();
        assert!(error.to_string().contains("a moves the stack pointer"));
    }

    #[test]
    fn a_kept_register_written_while_not_pushed_is_forgotten() {
        let text = "\
0000000000000010 <a>:
      10:\tlea    0x8(%rsp),%r10
      14:\tand    $0xfffffffffffffff0,%rsp
      18:\tmov    %rax,%r10
      1b:\tlea    -0x8(%r10),%rsp
";
        let error = frames_of(text).unwrap_err();
        assert!(error.to_string().contains("a moves the stack pointer"));
        let pushed = "\
0000000000000010 <a>:
      10:\tlea    0x8(%rsp),%r10
      14:\tand    $0xfffffffffffffff0,%rsp
      18:\tpush   %r10
      1a:\tsub    $0x20,%rsp
      1e:\tmov    $0x1000,%r10d
      24:\txor    %r10d,%r10d
      27:\tpop    %r10
      29:\tlea    -0x8(%r10),%rsp
";
        assert_eq!(
            frames_of(pushed).unwrap().taken,
            vec![("a".to_owned(), 0x10 + 0x20 + 8)]
        );
    }

    #[test]
    fn exactly_the_mark_passes_and_one_byte_more_does_not() {
        let at = "0000000000000010 <at>:\n  10:\tsub    $0x400,%rsp\n";
        assert!(frames_of(at).unwrap().larger().is_empty());
        let over = "0000000000000010 <over>:\n  10:\tpush   %rbx\n  11:\tsub    $0x3f9,%rsp\n";
        assert_eq!(
            frames_of(over).unwrap().larger(),
            vec![("over".to_owned(), 1025)]
        );
    }

    #[test]
    fn a_move_by_a_register_enter_or_a_stack_probe_is_refused() {
        for body in [
            "  10:\tsub    %rax,%rsp\n",
            "  10:\tenter  $0x10,$0x0\n",
            "  10:\tcall   20 <__chkstk>\n",
            "  10:\tmov    %rax,%rsp\n",
        ] {
            let text = format!("0000000000000010 <f>:\n{body}");
            assert!(frames_of(&text).is_err(), "{body}");
        }
    }

    #[test]
    fn a_push_the_next_instruction_pops_moves_nothing() {
        let text = "\
0000000000000010 <f>:
  10:\tpush   %rbx
  11:\tsub    $0x10,%rsp
  15:\tpush   $0x40
  17:\tpop    %rax
  18:\tpush   $0x2
  1a:\tpop    %rcx
  1b:\tpush   %r12
  1d:\tcall   30 <g>
";
        assert_eq!(
            frames_of(text).unwrap().taken,
            vec![("f".to_owned(), 0x10 + 16)]
        );
    }

    #[test]
    fn a_compare_with_the_stack_pointer_moves_nothing() {
        let text = "0000000000000010 <f>:\n  10:\tsub    $0x10,%rsp\n  14:\tcmp    %rcx,%rsp\n  17:\ttest   %rax,%rsp\n      1a:      \tcmpq\t%rcx, %rsp\n";
        assert_eq!(frames_of(text).unwrap().taken, vec![("f".to_owned(), 0x10)]);
    }

    #[test]
    fn every_move_down_is_added_up() {
        let twice =
            "0000000000000010 <twice>:\n  10:\tsub    $0x400,%rsp\n  17:\tsub    $0x400,%rsp\n";
        assert_eq!(
            frames_of(twice).unwrap().larger(),
            vec![("twice".to_owned(), 2048)]
        );
        let three = "\
0000000000000010 <three>:
  10:\tsub    $0x3e8,%rsp
  17:\tlea    -0x3e8(%rsp),%rsp
  1f:\tadd    $0xfffffffffffffc18,%rsp
";
        assert_eq!(
            frames_of(three).unwrap().larger(),
            vec![("three".to_owned(), 3000)]
        );
    }

    #[test]
    fn a_cold_part_is_counted_with_its_function() {
        let text = "\
0000000000000010 <f>:
  10:\tsub    $0x3f0,%rsp
0000000000000100 <f.cold>:
 100:\tsub    $0x3f0,%rsp
";
        let frames = frames_of(text).unwrap();
        assert_eq!(frames.functions, 2);
        assert_eq!(frames.larger(), vec![("f".to_owned(), 2016)]);
    }

    #[test]
    fn a_name_that_only_begins_with_cold_is_its_own_function() {
        let text = "\
0000000000000010 <Away.coldest>:
  10:\tsub    $0x300,%rsp
0000000000000100 <Away.colder>:
 100:\tsub    $0x300,%rsp
0000000000000200 <f.cold.12>:
 200:\tsub    $0x10,%rsp
0000000000000300 <f>:
 300:\tsub    $0x10,%rsp
";
        let frames = frames_of(text).unwrap();
        assert!(frames.larger().is_empty(), "{:?}", frames.taken);
        assert_eq!(
            frames.taken,
            vec![
                ("Away.colder".to_owned(), 0x300),
                ("Away.coldest".to_owned(), 0x300),
                ("f".to_owned(), 0x20)
            ]
        );
    }

    #[test]
    fn intel_syntax_is_refused_as_a_form_it_does_not_read() {
        let text = "\
0000000000000010 <f>:
  10:\tpush   rbp
  11:\tsub    rsp,0x1008
";
        let refused = frames_of(text).unwrap_err();
        assert!(
            refused.0.contains("none moves the stack pointer"),
            "{refused}"
        );
    }

    #[test]
    fn a_text_with_no_function_is_refused() {
        assert!(frames_of("not a disassembly\n").is_err());
    }
}
