//! The functions that cross between the module's Zig and its C, as the C
//! that Zig writes out declares them (`zig_extern` in host.c) against the
//! prototypes of c/virtax.h. The two are compiled as separate units, so no
//! compiler sees both: the module's build compares them and fails on a
//! function the header lacks, or on one whose return or arguments differ in
//! number or width.

use std::collections::BTreeMap;

/// How wide a value crosses: what a call between the two units depends on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Width {
    Nothing,
    Bytes(u8),
    Pointer,
}

/// One function's return and arguments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Shape {
    pub returns: Width,
    pub arguments: Vec<Width>,
}

impl std::fmt::Display for Width {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Nothing => f.write_str("void"),
            Self::Bytes(bytes) => write!(f, "{bytes} bytes"),
            Self::Pointer => f.write_str("a pointer"),
        }
    }
}

impl std::fmt::Display for Shape {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let arguments: Vec<String> = self.arguments.iter().map(ToString::to_string).collect();
        write!(f, "({}) returning {}", arguments.join(", "), self.returns)
    }
}

/// Why the Zig's functions and the header's prototypes do not match.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Mismatch {
    Unread {
        side: &'static str,
        text: String,
    },
    Missing {
        name: String,
    },
    Differs {
        name: String,
        zig: Shape,
        header: Shape,
    },
}

impl std::fmt::Display for Mismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unread { side, text } => write!(f, "cannot read a width in {side}: {text}"),
            Self::Missing { name } => {
                write!(
                    f,
                    "the Zig declares {name}, and c/virtax.h has no prototype for it"
                )
            }
            Self::Differs { name, zig, header } => {
                write!(f, "{name} is {zig} to the Zig and {header} in c/virtax.h")
            }
        }
    }
}

/// How many functions host.c declares, each found in `header` with the same
/// shape, or every mismatch.
pub fn compare(host_c: &str, header: &str) -> Result<usize, Vec<Mismatch>> {
    let mut mismatches = Vec::new();
    let zig = declared(
        host_c
            .lines()
            .filter_map(|line| line.strip_prefix("zig_extern ")),
        "host.c",
        &mut mismatches,
    );
    let without_preprocessor: String = header
        .lines()
        .filter(|line| !line.trim_start().starts_with('#'))
        .collect::<Vec<_>>()
        .join(" ");
    let prototypes = declared(
        without_preprocessor.split(';').map(str::trim),
        "c/virtax.h",
        &mut mismatches,
    );
    for (name, shape) in &zig {
        match prototypes.get(name) {
            None => mismatches.push(Mismatch::Missing { name: name.clone() }),
            Some(prototype) if prototype != shape => mismatches.push(Mismatch::Differs {
                name: name.clone(),
                zig: shape.clone(),
                header: prototype.clone(),
            }),
            Some(_) => {}
        }
    }
    if mismatches.is_empty() {
        Ok(zig.len())
    } else {
        Err(mismatches)
    }
}

fn declared<'a>(
    declarations: impl Iterator<Item = &'a str>,
    side: &'static str,
    mismatches: &mut Vec<Mismatch>,
) -> BTreeMap<String, Shape> {
    let mut found = BTreeMap::new();
    for declaration in declarations {
        let Some((name, returns, arguments)) = split(declaration.trim_end_matches(';')) else {
            continue;
        };
        let shape = || -> Option<Shape> {
            Some(Shape {
                returns: width(returns, false)?,
                arguments: arguments
                    .into_iter()
                    .map(|argument| width(argument, true))
                    .collect::<Option<Vec<_>>>()?,
            })
        };
        match shape() {
            Some(shape) => {
                if let Some(previous) = found.insert(name.to_owned(), shape.clone())
                    && previous != shape
                {
                    mismatches.push(Mismatch::Differs {
                        name: name.to_owned(),
                        zig: previous,
                        header: shape,
                    });
                }
            }
            None => mismatches.push(Mismatch::Unread {
                side,
                text: declaration.to_owned(),
            }),
        }
    }
    found
}

/// The name, the return type and the argument types of a declaration of a
/// function named virtax_*, or None for anything else.
fn split(declaration: &str) -> Option<(&str, &str, Vec<&str>)> {
    let at = declaration.find("virtax_")?;
    let open = at + declaration[at..].find('(')?;
    let name = &declaration[at..open];
    if !name
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    {
        return None;
    }
    let returns = declaration[..at].trim();
    let close = open + declaration[open..].rfind(')')?;
    let inside = declaration[open + 1..close].trim();
    if inside == "void" {
        return Some((name, returns, Vec::new()));
    }
    let mut arguments = Vec::new();
    let (mut depth, mut start) = (0_u32, 0);
    for (index, byte) in inside.bytes().enumerate() {
        match byte {
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            b',' if depth == 0 => {
                arguments.push(inside[start..index].trim());
                start = index + 1;
            }
            _ => {}
        }
    }
    arguments.push(inside[start..].trim());
    Some((name, returns, arguments))
}

/// The width of a return type, or of an argument with its name (`named`).
fn width(text: &str, named: bool) -> Option<Width> {
    if text.contains('*') {
        return Some(Width::Pointer);
    }
    let mut words: Vec<&str> = text
        .split_whitespace()
        .filter(|word| !matches!(*word, "const" | "volatile"))
        .collect();
    if named && words.len() > 1 {
        words.pop();
    }
    Some(match words.join(" ").as_str() {
        "void" => Width::Nothing,
        "bool" | "u8" | "s8" | "uint8_t" | "int8_t" | "char" | "signed char" | "unsigned char" => {
            Width::Bytes(1)
        }
        "u16" | "s16" | "uint16_t" | "int16_t" | "short" | "unsigned short" => Width::Bytes(2),
        "u32" | "s32" | "uint32_t" | "int32_t" | "int" | "signed int" | "unsigned int"
        | "unsigned" | "vm_fault_t" => Width::Bytes(4),
        "u64" | "s64" | "uint64_t" | "int64_t" | "uintptr_t" | "intptr_t" | "size_t" | "long"
        | "unsigned long" | "signed long" | "loff_t" | "pgoff_t" => Width::Bytes(8),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_same_widths_under_other_names_match() {
        let host_c = "zig_extern signed int virtax_copy_to_user(uint64_t a0, void const *a1, uintptr_t a2);\n\
                      zig_extern void virtax_parallel(void (*a0)(void *, uint32_t, uint32_t), void *a1, uint32_t a2);\n\
                      zig_extern uint32_t virtax_insert(void *a0, void *a1, bool a2);\n\
                      zig_extern void virtax_lock(void);\n";
        let header = "#ifndef X\nint virtax_copy_to_user(u64 to, const void *from, size_t size);\n\
                      void virtax_parallel(void (*run)(void *context, u32 part, u32 parts), void *context, u32 parts);\n\
                      vm_fault_t virtax_insert(struct vm_fault *vmf, struct page *page,\n\t\tbool write);\n\
                      void virtax_lock(void);\n#endif\n";
        assert_eq!(compare(host_c, header), Ok(4));
    }

    #[test]
    fn a_function_the_header_lacks_or_declares_wider_fails() {
        let host_c = "zig_extern void virtax_free(void *a0);\n\
                      zig_extern uint32_t virtax_fault_retry(void);\n\
                      zig_extern void virtax_zap(void *a0, uint64_t a1, uint64_t a2);\n";
        let header =
            "u64 virtax_fault_retry(void);\nvoid virtax_zap(struct inode *inode, u64 first);\n";
        let mismatches = compare(host_c, header).unwrap_err();
        assert_eq!(mismatches.len(), 3);
        assert!(mismatches.contains(&Mismatch::Missing {
            name: "virtax_free".to_owned()
        }));
    }
}
