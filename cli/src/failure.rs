use serde_json::{Map, Value};

pub use virtax_client::shape::Class;

pub trait Exit {
    fn exit(self) -> u8;
}

impl Exit for Class {
    fn exit(self) -> u8 {
        match self {
            Self::Invalid => 2,
            Self::Missing => 3,
            Self::Conflict => 4,
            Self::Exhausted => 5,
            Self::Forbidden => 6,
            Self::Unavailable => 7,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Failure {
    pub class: Class,
    pub reason: String,
    pub details: Vec<(String, Value)>,
}

impl Failure {
    pub fn new(class: Class, reason: impl Into<String>) -> Self {
        Self {
            class,
            reason: reason.into(),
            details: Vec::new(),
        }
    }

    pub fn invalid(reason: impl Into<String>) -> Self {
        Self::new(Class::Invalid, reason)
    }

    pub fn unavailable(reason: impl Into<String>) -> Self {
        Self::new(Class::Unavailable, reason)
    }

    pub fn unreadable(error: &clap::Error) -> Self {
        let rendered = error.render().to_string();
        let said: Vec<&str> = rendered
            .lines()
            .take_while(|line| !line.trim().is_empty())
            .map(str::trim)
            .collect();
        let said = said.join(" ");
        let reason = said.strip_prefix("error: ").unwrap_or(&said);
        Self::invalid(if reason.is_empty() {
            "the command line cannot be read"
        } else {
            reason
        })
    }

    pub fn unreadable_line(error: &clap::Error, root: clap::Command, words: &[String]) -> Self {
        use clap::error::{ContextKind, ContextValue, ErrorKind};

        let path = group_path(root.clone(), words);
        let group = group_at(root, &path);
        match error.kind() {
            ErrorKind::InvalidSubcommand if group.has_subcommands() => {
                let word = match error.get(ContextKind::InvalidSubcommand) {
                    Some(ContextValue::String(word)) => word.clone(),
                    _ => String::new(),
                };
                let nearest: Vec<Value> = nearest(&word, &group)
                    .into_iter()
                    .map(Value::from)
                    .collect();
                Self::invalid(format!(
                    "'{word}' is not one of the commands of {}",
                    path.join(" ")
                ))
                .detail("nearest", nearest)
            }
            _ => {
                let read = Self::unreadable(error);
                let meant = match error.get(ContextKind::SuggestedArg) {
                    Some(ContextValue::String(one)) => Some(one.clone()),
                    Some(ContextValue::Strings(many)) => many.last().cloned(),
                    _ => None,
                };
                match meant {
                    Some(meant) => Self::invalid(format!("{}; did you mean {meant}?", read.reason)),
                    None => read,
                }
            }
        }
    }

    pub fn detail(mut self, name: impl Into<String>, value: impl Into<Value>) -> Self {
        self.details.push((name.into(), value.into()));
        self
    }

    pub fn json(&self) -> Value {
        let mut fields = Map::new();
        fields.insert("failure".into(), self.class.name().into());
        fields.insert("reason".into(), self.reason.clone().into());
        for (name, value) in &self.details {
            fields.insert(name.clone(), value.clone());
        }
        Value::Object(fields)
    }
}

pub fn group_path(root: clap::Command, words: &[String]) -> Vec<String> {
    let mut path = vec![root.get_name().to_owned()];
    let mut group = root;
    for word in words.iter().skip(1) {
        if word == "--" {
            break;
        }
        if word.starts_with('-') {
            continue;
        }
        let Some(inner) = group.find_subcommand(word).cloned() else {
            break;
        };
        path.push(inner.get_name().to_owned());
        group = inner;
    }
    path
}

fn group_at(root: clap::Command, path: &[String]) -> clap::Command {
    path.iter().skip(1).fold(root, |group, name| {
        group.find_subcommand(name).cloned().unwrap_or(group)
    })
}

pub fn is_group(root: clap::Command, words: &[String]) -> bool {
    let path = group_path(root.clone(), words);
    group_at(root, &path).has_subcommands()
}

fn distance(from: &str, to: &str) -> usize {
    let to: Vec<char> = to.chars().collect();
    let mut row: Vec<usize> = (0..=to.len()).collect();
    for (i, a) in from.chars().enumerate() {
        let mut previous = row[0];
        row[0] = i + 1;
        for (j, b) in to.iter().enumerate() {
            let here = row[j + 1];
            row[j + 1] = (previous + usize::from(a != *b))
                .min(row[j] + 1)
                .min(here + 1);
            previous = here;
        }
    }
    row[to.len()]
}

fn nearest(word: &str, group: &clap::Command) -> Vec<String> {
    let mut known: Vec<(usize, String)> = group
        .get_subcommands()
        .filter(|command| !command.is_hide_set())
        .map(|command| {
            (
                distance(word, command.get_name()),
                command.get_name().to_owned(),
            )
        })
        .collect();
    let Some(least) = known.iter().map(|(far, _)| *far).min() else {
        return Vec::new();
    };
    known.retain(|(far, _)| *far == least);
    known.into_iter().take(3).map(|(_, name)| name).collect()
}

impl From<tonic::Status> for Failure {
    fn from(status: tonic::Status) -> Self {
        let failed = virtax_client::shape::failure(&status);
        Self {
            class: failed.class,
            reason: failed.reason,
            details: failed.details.into_iter().collect(),
        }
    }
}

impl From<virtax::Error> for Failure {
    fn from(error: virtax::Error) -> Self {
        if let virtax::Error::Transport(virtax::Transport::Broken { source }) = &error {
            let said = source
                .downcast_ref::<tonic::Status>()
                .map_or_else(|| source.to_string(), |status| status.message().to_owned());
            return Self::unavailable(said);
        }
        let class = match error.class() {
            Some(virtax::Class::Invalid) => Class::Invalid,
            Some(virtax::Class::Missing) => Class::Missing,
            Some(virtax::Class::Conflict) => Class::Conflict,
            Some(virtax::Class::Exhausted) => Class::Exhausted,
            Some(virtax::Class::Forbidden) => Class::Forbidden,
            Some(virtax::Class::Unavailable) | None => Class::Unavailable,
        };
        let details = match serde_json::to_value(&error) {
            Ok(Value::Object(fields)) => fields
                .into_iter()
                .filter(|(name, _)| name != "failure" && name != "reason")
                .collect(),
            _ => Vec::new(),
        };
        Self {
            class,
            reason: error.reason().into_owned(),
            details,
        }
    }
}

#[cfg(test)]
mod tests {
    use clap::{Arg, Command};

    use super::*;

    fn read(words: &[&str]) -> Failure {
        let command = Command::new("vx").subcommand(
            Command::new("get").arg(Arg::new("machine").value_name("MACHINE").required(true)),
        );
        let error = command.try_get_matches_from(words).unwrap_err();
        Failure::unreadable(&error)
    }

    #[test]
    fn an_unreadable_command_line_names_the_word() {
        assert_eq!(
            read(&["vx", "get"]).reason,
            "the following required arguments were not provided: <MACHINE>"
        );
        assert_eq!(
            read(&["vx", "get", "m-1", "--bogus"]).reason,
            "unexpected argument '--bogus' found"
        );
        assert_eq!(
            read(&["vx", "nosuch"]).reason,
            "unrecognized subcommand 'nosuch'"
        );
        assert_eq!(read(&["vx", "get"]).class, Class::Invalid);
    }

    #[test]
    fn no_room_shows_its_why_as_the_cluster_gives_it() {
        for why in [
            "no worker that could take it has an endpoint in the fabric with a session up",
            "no worker that could take it runs a build that knows connected networks",
            "its host has no endpoint in the fabric with a session up",
            "it runs a build that does not know connected networks",
        ] {
            let failure = Failure::from(virtax::Error::Exhausted(virtax::Exhausted::NoRoom {
                why: Some(why.to_owned()),
            }));
            assert_eq!(failure.class, Class::Exhausted);
            assert_eq!(
                crate::out::problem(&failure, crate::out::Stream::plain()),
                format!("error: no worker has room for the machine\n  why: {why}\n")
            );
            assert_eq!(failure.json()["why"], why);
        }
        let bare = Failure::from(virtax::Error::Exhausted(virtax::Exhausted::NoRoom {
            why: None,
        }));
        assert_eq!(
            crate::out::problem(&bare, crate::out::Stream::plain()),
            "error: no worker has room for the machine\n"
        );
    }

    #[test]
    fn a_disk_not_let_go_is_a_conflict_naming_the_disk_and_the_worker() {
        let failure = Failure::from(virtax::Error::Conflict(virtax::Conflict::DiskNotLetGo {
            disk: virtax::DiskId::from("dsk_d1"),
            worker: virtax::NodeName::from("worker-1"),
        }));
        assert_eq!(failure.class, Class::Conflict);
        assert_eq!(failure.reason, "another worker has not let the disk go yet");
        let json = failure.json();
        assert_eq!(json["disk"], "dsk_d1", "{json}");
        assert_eq!(json["worker"], "worker-1", "{json}");
    }
}
