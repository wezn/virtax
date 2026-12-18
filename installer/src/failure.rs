//! The failures the installer names as the spec does, printed as a problem:
//! `error: ` and the reason, then each detail on a line of its own.

use std::io::IsTerminal;
use std::path::PathBuf;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Lack {
    SealingKey,
    NodeKey,
    Authority,
}

impl Lack {
    pub fn word(self) -> &'static str {
        match self {
            Self::SealingKey => "sealing-key",
            Self::NodeKey => "node-key",
            Self::Authority => "authority",
        }
    }
}

/// The rules a release's build applies, oldest to newest.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
pub struct Applies {
    pub from: u32,
    pub to: u32,
}

/// What a host holds of a first run that stopped before its cluster was whole, made with a state the run was not
/// given: each thing to take off it with the command that removes it, in the order to run them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Leftovers {
    pub node: String,
    pub take_off: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Failure {
    StateNotWhole {
        state: PathBuf,
        lacks: Vec<Lack>,
    },
    NotThisCluster {
        nodes: Vec<String>,
        leftovers: Vec<Leftovers>,
    },
    NotTaken {
        why: virtax_license::Rejection,
    },
    RulesNotAgreed {
        needs: u32,
        agreed: u32,
        waits_for: Vec<String>,
    },
    CannotFollow {
        applies: Applies,
        agreed: u32,
    },
    NowhereToMove {
        worker: String,
        machines: usize,
    },
    NotChosen {
        offered: Vec<&'static str>,
    },
}

/// What a cluster on `agreed` goes through before a release that applies
/// `applies`, in words.
fn first(applies: Applies, agreed: u32) -> String {
    if agreed > applies.to {
        return format!(
            "the cluster is on rules {agreed}, newer than this release knows: a release that applies rules {agreed}"
        );
    }
    let through = match applies.from {
        5 => " (0.1.7, 0.1.8 or 0.1.9)",
        _ => "",
    };
    format!(
        "a release that applies rules {agreed} to {}{through}, and the cluster raised to rules {} by it (vx cluster version says when), then this release",
        applies.from, applies.from
    )
}

impl Failure {
    pub fn reason(&self) -> &'static str {
        match self {
            Self::StateNotWhole { .. } => {
                "the installer's state lacks something it made for this cluster"
            }
            Self::NotThisCluster { .. } => "the state is not the one this cluster was made with",
            Self::NotTaken { .. } => "the text is not a license this cluster takes",
            Self::RulesNotAgreed { .. } => {
                "the cluster's nodes do not all run a build that can do this yet"
            }
            Self::CannotFollow { .. } => {
                "the release's build cannot apply the rules the cluster has agreed to"
            }
            Self::NowhereToMove { .. } => {
                "the cluster's only worker has to change and runs machines, which have nowhere to move"
            }
            Self::NotChosen { .. } => "no starter was chosen",
        }
    }

    pub fn details(&self) -> Vec<(&'static str, String)> {
        match self {
            Self::StateNotWhole { state, lacks } => vec![
                ("state", state.display().to_string()),
                (
                    "lacks",
                    lacks
                        .iter()
                        .map(|lack| lack.word())
                        .collect::<Vec<_>>()
                        .join(", "),
                ),
            ],
            Self::NotThisCluster { nodes, leftovers } => {
                let mut details = vec![("nodes", nodes.join(", "))];
                if !leftovers.is_empty() {
                    details.push((
                        "leftovers",
                        leftovers
                            .iter()
                            .flat_map(|left| {
                                left.take_off
                                    .iter()
                                    .map(move |thing| format!("\n    {}: {thing}", left.node))
                            })
                            .collect(),
                    ));
                    details.push((
                        "stays",
                        "the packages a first run installed from the distribution (ca-certificates, curl, nftables): a new run takes them as they are".to_owned(),
                    ));
                }
                details
            }
            Self::NotTaken { why } => vec![("why", why.name().to_owned())],
            Self::RulesNotAgreed {
                needs,
                agreed,
                waits_for,
            } => vec![
                ("needs", needs.to_string()),
                ("agreed", agreed.to_string()),
                ("waitsFor", waits_for.join(", ")),
            ],
            Self::CannotFollow { applies, agreed } => vec![
                (
                    "applies",
                    format!("rules {} to {}", applies.from, applies.to),
                ),
                ("agreed", format!("rules {agreed}")),
                ("first", first(*applies, *agreed)),
            ],
            Self::NowhereToMove { worker, machines } => vec![
                ("worker", worker.clone()),
                ("machines", machines.to_string()),
                (
                    "first",
                    "stop or hibernate its machines (vx machine stop, vx machine hibernate) and run virtax-install up again; nothing was changed".to_owned(),
                ),
            ],
            Self::NotChosen { offered } => vec![("offered", offered.join(", "))],
        }
    }

    /// The exit of the failure's class: invalid 2, missing 3, conflict 4,
    /// unavailable 7.
    pub fn exit(&self) -> u8 {
        match self {
            Self::NotTaken { .. } => 2,
            Self::StateNotWhole { .. } => 3,
            Self::NotThisCluster { .. } => 4,
            Self::RulesNotAgreed { .. } => 7,
            Self::CannotFollow { .. } => 4,
            Self::NowhereToMove { .. } => 4,
            Self::NotChosen { .. } => 2,
        }
    }

    pub fn problem(&self, styled: bool) -> String {
        let lead = match styled {
            true => "\x1b[1;31merror:\x1b[0m",
            false => "error:",
        };
        let mut text = format!("{lead} {}\n", self.reason());
        for (name, value) in self.details() {
            let between = if value.starts_with('\n') { "" } else { " " };
            text.push_str(&format!("  {name}:{between}{value}\n"));
        }
        text
    }
}

impl std::fmt::Display for Failure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.reason())
    }
}

impl std::error::Error for Failure {}

/// Whether a problem on standard error is coloured: only on a terminal, and
/// not with NO_COLOR set.
pub fn styled() -> bool {
    std::io::stderr().is_terminal() && std::env::var_os("NO_COLOR").is_none()
}
