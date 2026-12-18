use std::collections::HashMap;
use std::str::FromStr;
use std::sync::LazyLock;

use base64::Engine;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD};
use prost::bytes::Bytes;
use prost_reflect::{
    DescriptorPool, DynamicMessage, EnumDescriptor, FieldDescriptor, Kind, MapKey,
    MessageDescriptor, OneofDescriptor, ReflectMessage, Value as Wire,
};
use serde_json::{Map, Number, Value};

static POOL: LazyLock<DescriptorPool> = LazyLock::new(|| {
    DescriptorPool::decode(include_bytes!(concat!(env!("OUT_DIR"), "/api.bin")).as_slice())
        .expect("the control API's descriptors are compiled into this crate")
});

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ShapeError {
    #[error("the control API has no message {0}")]
    NoSuchMessage(String),
    #[error("{field} is not {expected}")]
    Wrong {
        field: String,
        expected: &'static str,
    },
    #[error("{0} is not a field here")]
    Unknown(String),
    #[error("{field} cannot be {case}")]
    NoSuchCase { field: String, case: String },
    #[error("{field} is {kind} and no {kind} is given beside it: the kind's own object is missing")]
    NoBody { field: String, kind: String },
    #[error("{field} is missing: {body} is given without the kind beside it that says what it is")]
    NoKind { field: String, body: String },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Said {
    First,
    Later,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Class {
    Invalid,
    Missing,
    Conflict,
    Exhausted,
    Forbidden,
    Unavailable,
}

impl Class {
    pub fn of(code: tonic::Code) -> Self {
        match code {
            tonic::Code::InvalidArgument | tonic::Code::OutOfRange => Self::Invalid,
            tonic::Code::NotFound => Self::Missing,
            tonic::Code::FailedPrecondition | tonic::Code::AlreadyExists | tonic::Code::Aborted => {
                Self::Conflict
            }
            tonic::Code::ResourceExhausted => Self::Exhausted,
            tonic::Code::PermissionDenied | tonic::Code::Unauthenticated => Self::Forbidden,
            _ => Self::Unavailable,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Invalid => "invalid",
            Self::Missing => "missing",
            Self::Conflict => "conflict",
            Self::Exhausted => "exhausted",
            Self::Forbidden => "forbidden",
            Self::Unavailable => "unavailable",
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Failed {
    pub class: Class,
    pub reason: String,
    pub details: Map<String, Value>,
}

impl Failed {
    pub fn json(&self) -> Value {
        let mut fields = Map::new();
        fields.insert("failure".into(), self.class.name().into());
        fields.insert("reason".into(), self.reason.clone().into());
        fields.extend(self.details.clone());
        Value::Object(fields)
    }
}

pub fn pool() -> &'static DescriptorPool {
    &POOL
}

pub fn descriptor(full_name: &str) -> Option<MessageDescriptor> {
    POOL.get_message_by_name(full_name)
}

pub fn answer<M: prost::Message>(message: &M, full_name: &str) -> Value {
    answer_bytes(&message.encode_to_vec(), full_name)
}

pub fn answer_bytes(bytes: &[u8], full_name: &str) -> Value {
    descriptor(full_name)
        .and_then(|found| DynamicMessage::decode(found, bytes).ok())
        .map_or(Value::Null, |dynamic| answer_to_json(&dynamic))
}

pub fn answer_to_json(message: &DynamicMessage) -> Value {
    write(message)
}

pub fn to_json(message: &DynamicMessage) -> Value {
    match form(&message.descriptor()) {
        Form::Answer(_) => {
            let mut out = Map::new();
            fields(message, &mut out);
            Value::Object(out)
        }
        _ => write(message),
    }
}

pub fn request(json: &Value, full_name: &str) -> Result<DynamicMessage, ShapeError> {
    let found =
        descriptor(full_name).ok_or_else(|| ShapeError::NoSuchMessage(full_name.to_owned()))?;
    read(&found, json)
}

pub fn from_json(descriptor: MessageDescriptor, json: Value) -> Result<DynamicMessage, ShapeError> {
    read(&descriptor, &json)
}

pub fn case_from_json(
    outer: MessageDescriptor,
    case: &FieldDescriptor,
    json: Value,
) -> Result<DynamicMessage, ShapeError> {
    let mut message = DynamicMessage::new(outer);
    let value = match case.kind() {
        Kind::Message(inner) if !case.is_list() && !case.is_map() => {
            Wire::Message(read(&inner, &json)?)
        }
        _ => read_value(case, &json)?,
    };
    message.set_field(case, value);
    Ok(message)
}

pub fn lone_oneof(descriptor: &MessageDescriptor) -> Option<OneofDescriptor> {
    only_oneof(descriptor)
}

pub fn said(json: &Value, full_name: &str, at: Said) -> Result<DynamicMessage, ShapeError> {
    let found =
        descriptor(full_name).ok_or_else(|| ShapeError::NoSuchMessage(full_name.to_owned()))?;
    let Some(oneof) = only_oneof(&found) else {
        return read(&found, json);
    };
    let index = match at {
        Said::First => 0,
        Said::Later => 1,
    };
    let case = oneof
        .fields()
        .nth(index)
        .ok_or_else(|| ShapeError::NoSuchMessage(full_name.to_owned()))?;
    let value = match case.kind() {
        Kind::Message(_) => json.clone(),
        _ => {
            let object = object(json, case.json_name())?;
            if let Some(other) = object.keys().find(|key| *key != case.json_name()) {
                return Err(ShapeError::Unknown(other.clone()));
            }
            object
                .get(case.json_name())
                .cloned()
                .ok_or(ShapeError::Wrong {
                    field: case.json_name().to_owned(),
                    expected: "given",
                })?
        }
    };
    case_from_json(found, &case, value)
}

#[derive(Clone, PartialEq, prost::Message)]
struct Any {
    #[prost(string, tag = "1")]
    type_url: String,
    #[prost(bytes = "vec", tag = "2")]
    value: Vec<u8>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(message, repeated, tag = "3")]
    details: Vec<Any>,
}

fn detail(any: &Any) -> Option<Map<String, Value>> {
    let name = any.type_url.rsplit('/').next()?;
    let dynamic = DynamicMessage::decode(descriptor(name)?, any.value.as_slice()).ok()?;
    match to_json(&dynamic) {
        Value::Object(fields) => Some(fields),
        _ => None,
    }
}

pub fn failure(status: &tonic::Status) -> Failed {
    let mut details = Map::new();
    if let Ok(decoded) = <RpcStatus as prost::Message>::decode(status.details()) {
        for (name, value) in decoded.details.iter().filter_map(detail).flatten() {
            if name != "failure" && name != "reason" {
                details.insert(name, value);
            }
        }
    }
    let reason = match (status.code(), status.message()) {
        (tonic::Code::Unimplemented, "" | "Not yet implemented") => {
            "the API does not do this yet".to_owned()
        }
        (_, message) => message.to_owned(),
    };
    Failed {
        class: Class::of(status.code()),
        reason,
        details,
    }
}

enum Form {
    Time,
    Wrapper(FieldDescriptor),
    Answer(OneofDescriptor),
    Only(OneofDescriptor),
    Start,
    Fields,
}

enum Style {
    Tagged,
    Keyed,
    Nested(&'static str),
    Cases,
    Bare(FieldDescriptor),
    Word(FieldDescriptor),
    With,
}

fn real_oneofs(message: &MessageDescriptor) -> impl Iterator<Item = OneofDescriptor> + '_ {
    message.oneofs().filter(|oneof| !oneof.is_synthetic())
}

fn in_oneof(field: &FieldDescriptor) -> bool {
    field
        .containing_oneof()
        .is_some_and(|oneof| !oneof.is_synthetic())
}

fn only_oneof(message: &MessageDescriptor) -> Option<OneofDescriptor> {
    let mut oneofs = real_oneofs(message);
    let oneof = oneofs.next()?;
    (oneofs.next().is_none() && message.fields().all(|field| in_oneof(&field))).then_some(oneof)
}

fn all_messages(oneof: &OneofDescriptor) -> bool {
    oneof
        .fields()
        .all(|field| matches!(field.kind(), Kind::Message(_)))
}

fn has_other_fields(message: &MessageDescriptor, oneof: &OneofDescriptor) -> bool {
    message.fields().any(|field| {
        field
            .containing_oneof()
            .is_none_or(|other| other.name() != oneof.name())
    })
}

fn form(message: &MessageDescriptor) -> Form {
    match message.full_name() {
        "google.protobuf.Timestamp" => return Form::Time,
        "virtax.machine.Start" => return Form::Start,
        "virtax.machine.AddressBlocks" => {
            if let Some(blocks) = message.fields().next() {
                return Form::Wrapper(blocks);
            }
        }
        _ => {}
    }
    if let Some(oneof) = only_oneof(message) {
        return match (all_messages(&oneof), message.name().ends_with("Answer")) {
            (true, true) => Form::Answer(oneof),
            (true, false) => Form::Fields,
            (false, _) => Form::Only(oneof),
        };
    }
    let mut fields = message.fields();
    match (fields.next(), fields.next()) {
        (Some(field), None) if !in_oneof(&field) && field.name() == snake(message.name()) => {
            Form::Wrapper(field)
        }
        _ => Form::Fields,
    }
}

fn case_named(oneof: &OneofDescriptor, name: &str) -> Option<FieldDescriptor> {
    oneof.fields().find(|field| field.name() == name)
}

fn style(oneof: &OneofDescriptor) -> Style {
    let bare = |name| case_named(oneof, name).map_or(Style::Cases, Style::Bare);
    match (oneof.parent_message().full_name(), oneof.name()) {
        ("virtax.cluster.Certificate", "source") => Style::Nested("kind"),
        ("virtax.cluster.Host", "dns") => Style::Nested("by"),
        (
            "virtax.machine.Extern" | "virtax.machine.ExternSeen" | "virtax.machine.ExternChange",
            "kind",
        ) => Style::Keyed,
        ("virtax.control.access.MeAnswer", "with") => Style::With,
        ("virtax.machine.PortOrRange", _) => bare("port"),
        ("virtax.machine.Egress", _) => bare("everything"),
        ("virtax.control.host.CertificateChoice", _) => bare("certificate"),
        ("virtax.cluster.Overcommit", _) => {
            case_named(oneof, "disabled").map_or(Style::Cases, Style::Word)
        }
        _ if all_messages(oneof) => Style::Tagged,
        _ => match secret_or(oneof) {
            Some(text) => Style::Bare(text),
            None => Style::Cases,
        },
    }
}

fn secret_or(oneof: &OneofDescriptor) -> Option<FieldDescriptor> {
    let mut cases = oneof.fields();
    let (first, second) = (cases.next()?, cases.next()?);
    if cases.next().is_some() {
        return None;
    }
    let is_ref = |field: &FieldDescriptor| matches!(field.kind(), Kind::Message(inner) if inner.full_name() == "virtax.machine.SecretRef");
    match (first.kind(), second.kind()) {
        (Kind::String, _) if is_ref(&second) => Some(first),
        (_, Kind::String) if is_ref(&first) => Some(second),
        _ => None,
    }
}

fn beside(field: &FieldDescriptor) -> bool {
    let Kind::Message(inner) = field.kind() else {
        return false;
    };
    if field.is_list() || field.is_map() {
        return false;
    }
    matches!(
        inner.full_name(),
        "virtax.machine.Described" | "virtax.machine.Matching"
    ) || matches!(
        (field.parent_message().full_name(), field.name()),
        ("virtax.cluster.Member", "node")
            | ("virtax.machine.Inside", "run" | "environment")
            | ("virtax.control.inside.ExecStart", "exec")
            | ("virtax.machine.FromOci", "size" | "inside")
            | ("virtax.machine.FromEfi", "size")
            | ("virtax.control.machine.CreateRequest", "start")
            | ("virtax.control.issuer.GetAnswer", "issuer")
    )
}

fn unsaid(field: &FieldDescriptor) -> bool {
    matches!(
        (field.parent_message().full_name(), field.name()),
        ("virtax.cluster.IssuerSeen.Acme", "challenge")
    )
}

fn node_kind(message: &MessageDescriptor) -> Option<&'static str> {
    match message.full_name() {
        "virtax.cluster.Control" => Some("control"),
        "virtax.cluster.Ingress" => Some("ingress"),
        "virtax.cluster.Worker" => Some("worker"),
        _ => None,
    }
}

fn flat_case(case: &FieldDescriptor) -> Option<MessageDescriptor> {
    match case.kind() {
        Kind::Message(inner) if inner.get_field_by_name(case.name()).is_some() => Some(inner),
        _ => None,
    }
}

fn snake(name: &str) -> String {
    let mut out = String::with_capacity(name.len() + 4);
    for (index, character) in name.chars().enumerate() {
        if character.is_ascii_uppercase() && index > 0 {
            out.push('_');
        }
        out.push(character.to_ascii_lowercase());
    }
    out
}

/// What a kind this build does not know is written as: a message of one of
/// several kinds whose kind is none of those this build has, as from a newer
/// build, reads back as this kind and nothing beside it.
const UNKNOWN_KIND: &str = "unknown";

fn kebab(name: &str) -> String {
    name.replace('_', "-")
}

fn camel(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    let mut upper = false;
    for character in name.chars() {
        if character == '_' {
            upper = true;
        } else if upper {
            out.push(character.to_ascii_uppercase());
            upper = false;
        } else {
            out.push(character);
        }
    }
    out
}

fn enum_word(owner: &EnumDescriptor, value: &str) -> String {
    let prefix = format!("{}_", snake(owner.name()).to_ascii_uppercase());
    value
        .strip_prefix(prefix.as_str())
        .unwrap_or(value)
        .to_ascii_lowercase()
        .replace('_', "-")
}

fn write(message: &DynamicMessage) -> Value {
    let descriptor = message.descriptor();
    match form(&descriptor) {
        Form::Time => message
            .transcode_to::<prost_types::Timestamp>()
            .map_or(Value::Null, |at| Value::String(at.to_string())),
        Form::Wrapper(field) => value_json(&field, &message.get_field(&field)),
        Form::Answer(oneof) => chosen(message, &oneof).map_or_else(
            || Value::Object(Map::new()),
            |(_, value)| match value {
                Wire::Message(inner) => write(&inner),
                _ => Value::Null,
            },
        ),
        Form::Only(oneof) => oneof_value(message, &oneof).unwrap_or(Value::Object(Map::new())),
        Form::Start | Form::Fields => {
            let mut out = Map::new();
            fields(message, &mut out);
            Value::Object(out)
        }
    }
}

fn chosen(message: &DynamicMessage, oneof: &OneofDescriptor) -> Option<(FieldDescriptor, Wire)> {
    oneof
        .fields()
        .find(|field| message.has_field(field))
        .map(|field| {
            let value = message.get_field(&field).into_owned();
            (field, value)
        })
}

fn oneof_value(message: &DynamicMessage, oneof: &OneofDescriptor) -> Option<Value> {
    let (case, value) = chosen(message, oneof)?;
    let alone = |case: &FieldDescriptor, value: &Wire| {
        let mut object = Map::new();
        object.insert(case.json_name().to_owned(), value_json(case, value));
        Value::Object(object)
    };
    Some(match (style(oneof), &value) {
        (Style::With, Wire::String(key)) => Value::String(key.clone()),
        (Style::With, _) => Value::String("session".into()),
        (Style::Bare(bare), _) if bare == case => value_json(&case, &value),
        (Style::Word(word), _) if word == case => Value::String(word.name().to_owned()),
        (Style::Word(_), _) => value_json(&case, &value),
        (Style::Bare(_), Wire::Message(inner)) => write(inner),
        (Style::Cases, Wire::Message(inner)) if flat_case(&case).is_some() => write(inner),
        _ => alone(&case, &value),
    })
}

fn fields(message: &DynamicMessage, out: &mut Map<String, Value>) {
    let descriptor = message.descriptor();
    if matches!(form(&descriptor), Form::Start) {
        start_fields(message, out);
        return;
    }
    if let Some(kind) = node_kind(&descriptor) {
        out.insert("kind".into(), kind.into());
    }
    for field in descriptor
        .fields()
        .filter(|field| !in_oneof(field) && !unsaid(field))
    {
        if field.supports_presence() && !message.has_field(&field) {
            continue;
        }
        let value = message.get_field(&field);
        if beside(&field) {
            if let Wire::Message(inner) = value.as_ref() {
                fields(inner, out);
            }
            continue;
        }
        out.insert(field.json_name().to_owned(), value_json(&field, &value));
    }
    for oneof in real_oneofs(&descriptor) {
        let Some((case, value)) = chosen(message, &oneof) else {
            if matches!(style(&oneof), Style::Keyed) {
                out.insert(camel(oneof.name()), UNKNOWN_KIND.into());
            }
            continue;
        };
        let name = camel(oneof.name());
        match (style(&oneof), &value) {
            (Style::Tagged, Wire::Message(inner)) => {
                out.insert(name, kebab(case.name()).into());
                fields(inner, out);
            }
            (Style::Keyed, Wire::Message(inner)) => {
                out.insert(name, kebab(case.name()).into());
                out.insert(kebab(case.name()), write(inner));
            }
            (Style::Nested(tag), Wire::Message(inner)) => {
                let mut nested = Map::new();
                nested.insert(tag.into(), kebab(case.name()).into());
                fields(inner, &mut nested);
                out.insert(name, Value::Object(nested));
            }
            _ => match oneof_value(message, &oneof) {
                Some(Value::Object(object)) if !has_other_fields(&descriptor, &oneof) => {
                    out.extend(object);
                }
                Some(written) => {
                    out.insert(name, written);
                }
                None => {}
            },
        }
    }
}

fn start_fields(message: &DynamicMessage, out: &mut Map<String, Value>) {
    let descriptor = message.descriptor();
    let Some(oneof) = only_oneof(&descriptor) else {
        return;
    };
    let Some((case, Wire::Message(inner))) = chosen(message, &oneof) else {
        return;
    };
    let mut from = Map::new();
    if flat_case(&case).is_none() {
        from.insert("kind".into(), kebab(case.name()).into());
    }
    for field in inner.descriptor().fields() {
        if field.supports_presence() && !inner.has_field(&field) {
            continue;
        }
        let value = inner.get_field(&field);
        match value.as_ref() {
            Wire::Message(part) if beside(&field) => fields(part, out),
            _ => {
                from.insert(field.json_name().to_owned(), value_json(&field, &value));
            }
        }
    }
    out.insert(camel(oneof.name()), Value::Object(from));
}

fn value_json(field: &FieldDescriptor, value: &Wire) -> Value {
    match (value, field.kind()) {
        (Wire::List(items), kind) => {
            Value::Array(items.iter().map(|item| single(&kind, item)).collect())
        }
        (Wire::Map(entries), Kind::Message(entry)) => {
            let kind = entry.map_entry_value_field().kind();
            Value::Object(
                entries
                    .iter()
                    .map(|(key, item)| (key_text(key), single(&kind, item)))
                    .collect(),
            )
        }
        (_, kind) => single(&kind, value),
    }
}

fn key_text(key: &MapKey) -> String {
    match key {
        MapKey::Bool(value) => value.to_string(),
        MapKey::I32(value) => value.to_string(),
        MapKey::I64(value) => value.to_string(),
        MapKey::U32(value) => value.to_string(),
        MapKey::U64(value) => value.to_string(),
        MapKey::String(value) => value.clone(),
    }
}

fn single(kind: &Kind, value: &Wire) -> Value {
    match value {
        Wire::Bool(value) => Value::Bool(*value),
        Wire::I32(value) => (*value).into(),
        Wire::I64(value) => (*value).into(),
        Wire::U32(value) => (*value).into(),
        Wire::U64(value) => (*value).into(),
        Wire::F32(value) => Number::from_f64(f64::from(*value)).map_or(Value::Null, Value::Number),
        Wire::F64(value) => Number::from_f64(*value).map_or(Value::Null, Value::Number),
        Wire::String(value) => Value::String(value.clone()),
        Wire::Bytes(value) => Value::String(STANDARD.encode(value)),
        Wire::EnumNumber(number) => match kind {
            Kind::Enum(owner) => owner.get_value(*number).map_or_else(
                || (*number).into(),
                |found| Value::String(enum_word(owner, found.name())),
            ),
            _ => (*number).into(),
        },
        Wire::Message(inner) => write(inner),
        Wire::List(_) | Wire::Map(_) => Value::Null,
    }
}

fn object<'a>(json: &'a Value, field: &str) -> Result<&'a Map<String, Value>, ShapeError> {
    json.as_object().ok_or_else(|| ShapeError::Wrong {
        field: field.to_owned(),
        expected: "an object",
    })
}

fn read(descriptor: &MessageDescriptor, json: &Value) -> Result<DynamicMessage, ShapeError> {
    let mut message = DynamicMessage::new(descriptor.clone());
    match form(descriptor) {
        Form::Time => {
            let at = json
                .as_str()
                .and_then(|text| prost_types::Timestamp::from_str(text).ok())
                .ok_or_else(|| ShapeError::Wrong {
                    field: descriptor.name().to_owned(),
                    expected: "a time in RFC 3339",
                })?;
            message.transcode_from(&at).map_err(|_| ShapeError::Wrong {
                field: descriptor.name().to_owned(),
                expected: "a time in RFC 3339",
            })?;
        }
        Form::Wrapper(field) => message.set_field(&field, read_value(&field, json)?),
        Form::Answer(oneof) => {
            let (case, inner) = oneof
                .fields()
                .find_map(|case| match case.kind() {
                    Kind::Message(inner) => read(&inner, json).ok().map(|inner| (case, inner)),
                    _ => None,
                })
                .ok_or_else(|| ShapeError::Wrong {
                    field: descriptor.name().to_owned(),
                    expected: "one of its answers",
                })?;
            message.set_field(&case, Wire::Message(inner));
        }
        Form::Only(oneof) => read_oneof(&mut message, &oneof, json)?,
        Form::Start | Form::Fields => {
            let mut given = object(json, descriptor.name())?.clone();
            message = take(descriptor, &mut given)?;
            if let Some(left) = given.keys().next() {
                return Err(ShapeError::Unknown(left.clone()));
            }
        }
    }
    Ok(message)
}

fn take_field(
    message: &mut DynamicMessage,
    field: &FieldDescriptor,
    given: &mut Map<String, Value>,
) -> Result<(), ShapeError> {
    if beside(field) {
        if let Kind::Message(inner) = field.kind() {
            let before = given.len();
            let part = take(&inner, given)?;
            if given.len() < before {
                message.set_field(field, Wire::Message(part));
            }
        }
        return Ok(());
    }
    let said = given
        .remove(field.json_name())
        .or_else(|| given.remove(field.name()));
    match said {
        None | Some(Value::Null) => Ok(()),
        Some(value) => {
            message.set_field(field, read_value(field, &value)?);
            Ok(())
        }
    }
}

const NAMED_OR_GIVEN: &[(&str, &str, &str)] = &[(
    "virtax.control.disk.FromImageRequest",
    "credentials",
    "credential",
)];

fn named_or_given(descriptor: &MessageDescriptor, given: &mut Map<String, Value>) {
    for (message, field, named) in NAMED_OR_GIVEN {
        if descriptor.full_name() == *message
            && let Some(Value::String(id)) = given.get(*field).cloned()
        {
            given.remove(*field);
            given.insert((*named).to_owned(), Value::String(id));
        }
    }
}

fn take(
    descriptor: &MessageDescriptor,
    given: &mut Map<String, Value>,
) -> Result<DynamicMessage, ShapeError> {
    if matches!(form(descriptor), Form::Start) {
        return take_start(descriptor, given);
    }
    named_or_given(descriptor, given);
    let mut message = DynamicMessage::new(descriptor.clone());
    if let Some(kind) = node_kind(descriptor)
        && let Some(said) = given.remove("kind")
        && said != kind
    {
        return Err(ShapeError::NoSuchCase {
            field: "kind".into(),
            case: said.to_string(),
        });
    }
    for field in descriptor.fields().filter(|field| !in_oneof(field)) {
        take_field(&mut message, &field, given)?;
    }
    for oneof in real_oneofs(descriptor) {
        let name = camel(oneof.name());
        match style(&oneof) {
            Style::Tagged => {
                if let Some(tag) = given.remove(&name) {
                    let (case, inner) = tagged_case(&oneof, &name, &tag)?;
                    let part = take(&inner, given)?;
                    message.set_field(&case, Wire::Message(part));
                }
            }
            Style::Keyed => {
                if let Some(tag) = given.remove(&name) {
                    let (case, inner) = tagged_case(&oneof, &name, &tag)?;
                    let said =
                        given
                            .remove(&kebab(case.name()))
                            .ok_or_else(|| ShapeError::NoBody {
                                field: name.clone(),
                                kind: kebab(case.name()),
                            })?;
                    message.set_field(&case, Wire::Message(read(&inner, &said)?));
                } else if let Some(body) = oneof
                    .fields()
                    .map(|case| kebab(case.name()))
                    .find(|body| given.contains_key(body))
                {
                    return Err(ShapeError::NoKind { field: name, body });
                }
            }
            Style::Nested(tag) => {
                if let Some(value) = given.remove(&name) {
                    let mut nested = object(&value, &name)?.clone();
                    let said = nested.remove(tag).unwrap_or(Value::Null);
                    let (case, inner) = tagged_case(&oneof, tag, &said)?;
                    let part = take(&inner, &mut nested)?;
                    if let Some(left) = nested.keys().next() {
                        return Err(ShapeError::Unknown(left.clone()));
                    }
                    message.set_field(&case, Wire::Message(part));
                }
            }
            _ if has_other_fields(descriptor, &oneof) => {
                if let Some(value) = given.remove(&name).filter(|value| !value.is_null()) {
                    read_oneof(&mut message, &oneof, &value)?;
                }
            }
            _ => {
                for case in oneof.fields() {
                    if let Some(value) = given.remove(case.json_name()) {
                        message.set_field(&case, read_value(&case, &value)?);
                    }
                }
            }
        }
    }
    Ok(message)
}

fn tagged_case(
    oneof: &OneofDescriptor,
    field: &str,
    said: &Value,
) -> Result<(FieldDescriptor, MessageDescriptor), ShapeError> {
    let word = said.as_str().ok_or_else(|| ShapeError::Wrong {
        field: field.to_owned(),
        expected: "a name",
    })?;
    oneof
        .fields()
        .find(|case| kebab(case.name()) == word)
        .and_then(|case| match case.kind() {
            Kind::Message(inner) => Some((case, inner)),
            _ => None,
        })
        .ok_or_else(|| ShapeError::NoSuchCase {
            field: field.to_owned(),
            case: word.to_owned(),
        })
}

fn take_start(
    descriptor: &MessageDescriptor,
    given: &mut Map<String, Value>,
) -> Result<DynamicMessage, ShapeError> {
    let mut message = DynamicMessage::new(descriptor.clone());
    let Some(oneof) = only_oneof(descriptor) else {
        return Ok(message);
    };
    let name = camel(oneof.name());
    let Some(value) = given.remove(&name) else {
        return Ok(message);
    };
    let mut from = object(&value, &name)?.clone();
    let (case, inner) = match from.remove("kind") {
        Some(said) => tagged_case(&oneof, "kind", &said)?,
        None => oneof
            .fields()
            .find_map(|case| flat_case(&case).map(|inner| (case, inner)))
            .ok_or_else(|| ShapeError::Wrong {
                field: name.clone(),
                expected: "what the machine starts from",
            })?,
    };
    let mut part = DynamicMessage::new(inner.clone());
    for field in inner.fields() {
        if beside(&field) {
            take_field(&mut part, &field, given)?;
        } else {
            take_field(&mut part, &field, &mut from)?;
        }
    }
    if let Some(left) = from.keys().next() {
        return Err(ShapeError::Unknown(left.clone()));
    }
    message.set_field(&case, Wire::Message(part));
    Ok(message)
}

fn read_oneof(
    message: &mut DynamicMessage,
    oneof: &OneofDescriptor,
    json: &Value,
) -> Result<(), ShapeError> {
    let name = camel(oneof.name());
    match style(oneof) {
        Style::With => {
            let word = json.as_str().ok_or_else(|| ShapeError::Wrong {
                field: name.clone(),
                expected: "session or a key's id",
            })?;
            let (case, value) = match word {
                "session" => (case_named(oneof, "session"), Wire::Bool(true)),
                key => (case_named(oneof, "key"), Wire::String(key.to_owned())),
            };
            if let Some(case) = case {
                message.set_field(&case, value);
            }
            Ok(())
        }
        Style::Word(word) => {
            if json.as_str() == Some(word.name()) {
                message.set_field(&word, Wire::Bool(true));
                return Ok(());
            }
            let Some(case) = oneof.fields().find(|case| case != &word) else {
                return Err(ShapeError::Wrong {
                    field: name,
                    expected: "a number or the word it takes",
                });
            };
            message.set_field(&case, read_value(&case, json)?);
            Ok(())
        }
        Style::Bare(bare) if !json.is_object() => match read_value(&bare, json) {
            Ok(value) => {
                message.set_field(&bare, value);
                Ok(())
            }
            Err(error) => match message_case(oneof) {
                Some((case, inner)) => {
                    message.set_field(&case, Wire::Message(read(&inner, json)?));
                    Ok(())
                }
                None => Err(error),
            },
        },
        Style::Bare(_) => {
            let given = object(json, &name)?;
            if let Some(case) = oneof.fields().find(|case| {
                !matches!(case.kind(), Kind::Message(_)) && given.contains_key(case.json_name())
            }) {
                return set_alone(message, &case, given);
            }
            let (case, inner) = message_case(oneof).ok_or_else(|| ShapeError::Wrong {
                field: name.clone(),
                expected: "one of its cases",
            })?;
            message.set_field(&case, Wire::Message(read(&inner, json)?));
            Ok(())
        }
        Style::Cases | Style::Tagged | Style::Keyed | Style::Nested(_) => {
            let given = object(json, &name)?;
            let case = oneof
                .fields()
                .find(|case| given.contains_key(case.json_name()))
                .or_else(|| oneof.fields().find(|case| flat_case(case).is_some()))
                .ok_or_else(|| ShapeError::Wrong {
                    field: name.clone(),
                    expected: "one of its cases",
                })?;
            match flat_case(&case) {
                Some(inner) => {
                    message.set_field(&case, Wire::Message(read(&inner, json)?));
                    Ok(())
                }
                None => set_alone(message, &case, given),
            }
        }
    }
}

fn message_case(oneof: &OneofDescriptor) -> Option<(FieldDescriptor, MessageDescriptor)> {
    oneof.fields().find_map(|case| match case.kind() {
        Kind::Message(inner) => Some((case, inner)),
        _ => None,
    })
}

fn set_alone(
    message: &mut DynamicMessage,
    case: &FieldDescriptor,
    given: &Map<String, Value>,
) -> Result<(), ShapeError> {
    if let Some(other) = given.keys().find(|key| *key != case.json_name()) {
        return Err(ShapeError::Unknown(other.clone()));
    }
    if let Some(value) = given.get(case.json_name()) {
        message.set_field(case, read_value(case, value)?);
    }
    Ok(())
}

fn read_value(field: &FieldDescriptor, json: &Value) -> Result<Wire, ShapeError> {
    let name = field.json_name();
    match field.kind() {
        Kind::Message(entry) if field.is_map() => {
            let key_kind = entry.map_entry_key_field().kind();
            let value_kind = entry.map_entry_value_field().kind();
            let mut entries = HashMap::new();
            for (key, value) in object(json, name)? {
                entries.insert(
                    read_key(&key_kind, key, name)?,
                    read_single(&value_kind, value, name)?,
                );
            }
            Ok(Wire::Map(entries))
        }
        kind if field.is_list() => {
            let items = json.as_array().ok_or_else(|| ShapeError::Wrong {
                field: name.to_owned(),
                expected: "a list",
            })?;
            items
                .iter()
                .map(|item| read_single(&kind, item, name))
                .collect::<Result<_, _>>()
                .map(Wire::List)
        }
        kind => read_single(&kind, json, name),
    }
}

fn read_key(kind: &Kind, key: &str, name: &str) -> Result<MapKey, ShapeError> {
    let wrong = || ShapeError::Wrong {
        field: format!("{name}.{key}"),
        expected: "a key of its kind",
    };
    match kind {
        Kind::String => Ok(MapKey::String(key.to_owned())),
        Kind::Bool => key.parse().map(MapKey::Bool).map_err(|_| wrong()),
        Kind::Int32 | Kind::Sint32 | Kind::Sfixed32 => {
            key.parse().map(MapKey::I32).map_err(|_| wrong())
        }
        Kind::Int64 | Kind::Sint64 | Kind::Sfixed64 => {
            key.parse().map(MapKey::I64).map_err(|_| wrong())
        }
        Kind::Uint32 | Kind::Fixed32 => key.parse().map(MapKey::U32).map_err(|_| wrong()),
        Kind::Uint64 | Kind::Fixed64 => key.parse().map(MapKey::U64).map_err(|_| wrong()),
        _ => Err(wrong()),
    }
}

fn read_single(kind: &Kind, json: &Value, name: &str) -> Result<Wire, ShapeError> {
    let wrong = |expected| ShapeError::Wrong {
        field: name.to_owned(),
        expected,
    };
    match kind {
        Kind::Double => json.as_f64().map(Wire::F64).ok_or(wrong("a number")),
        Kind::Float => json
            .as_f64()
            .map(|value| Wire::F32(value as f32))
            .ok_or(wrong("a number")),
        Kind::Int32 | Kind::Sint32 | Kind::Sfixed32 => signed(json)
            .and_then(|value| i32::try_from(value).ok())
            .map(Wire::I32)
            .ok_or(wrong("a whole number")),
        Kind::Int64 | Kind::Sint64 | Kind::Sfixed64 => {
            signed(json).map(Wire::I64).ok_or(wrong("a whole number"))
        }
        Kind::Uint32 | Kind::Fixed32 => unsigned(json)
            .and_then(|value| u32::try_from(value).ok())
            .map(Wire::U32)
            .ok_or(wrong("a whole number, not below 0")),
        Kind::Uint64 | Kind::Fixed64 => unsigned(json)
            .map(Wire::U64)
            .ok_or(wrong("a whole number, not below 0")),
        Kind::Bool => json.as_bool().map(Wire::Bool).ok_or(wrong("true or false")),
        Kind::String => json
            .as_str()
            .map(|text| Wire::String(text.to_owned()))
            .ok_or(wrong("a string")),
        Kind::Bytes => json
            .as_str()
            .and_then(base64)
            .map(|bytes| Wire::Bytes(Bytes::from(bytes)))
            .ok_or(wrong("base64")),
        Kind::Enum(owner) => {
            if let Some(number) = json.as_i64().and_then(|number| i32::try_from(number).ok())
                && owner.get_value(number).is_some()
            {
                return Ok(Wire::EnumNumber(number));
            }
            let word = json.as_str().ok_or(wrong("a name"))?;
            owner
                .values()
                .find(|value| enum_word(owner, value.name()) == word)
                .map(|value| Wire::EnumNumber(value.number()))
                .ok_or_else(|| ShapeError::NoSuchCase {
                    field: name.to_owned(),
                    case: word.to_owned(),
                })
        }
        Kind::Message(inner) => read(inner, json).map(Wire::Message),
    }
}

fn signed(json: &Value) -> Option<i64> {
    json.as_i64().or_else(|| json.as_str()?.parse().ok())
}

fn unsigned(json: &Value) -> Option<u64> {
    json.as_u64().or_else(|| json.as_str()?.parse().ok())
}

fn base64(text: &str) -> Option<Vec<u8>> {
    [STANDARD, URL_SAFE, STANDARD_NO_PAD, URL_SAFE_NO_PAD]
        .iter()
        .find_map(|engine| engine.decode(text).ok())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use serde_json::json;
    use virtax_cluster_proto as cluster;
    use virtax_control_api as api;
    use virtax_machine::proto as machine;

    use super::*;

    fn at() -> prost_types::Timestamp {
        prost_types::Timestamp {
            seconds: 1_796_000_592,
            nanos: 0,
        }
    }

    fn wire<M: prost::Message + Default>(json: &Value, name: &str) -> M {
        request(json, name)
            .expect("the JSON is the message's shape")
            .transcode_to()
            .expect("the message decodes")
    }

    fn placed() -> cluster::Placed {
        cluster::Placed {
            arriving: None,
            id: "mac-1".into(),
            waiting: None,
            called_off: None,
            from: None,
            moving: None,
            gently: None,
            shape: Some(machine::Shape {
                cpus: 2,
                memory: 2 << 30,
                most: None,
                kind: machine::Kind::Oci.into(),
                devices: vec![
                    machine::Device {
                        kind: Some(machine::device::Kind::Block(machine::BlockDevice {
                            name: "boot".into(),
                            disk: "dsk-1".into(),
                            mount_at: None,
                        })),
                    },
                    machine::Device {
                        kind: Some(machine::device::Kind::Net(machine::NetDevice {
                            scope: None,
                            name: "eth0".into(),
                            network: "net-1".into(),
                            address: Some("10.0.0.2".into()),
                            egress: Some(machine::Egress {
                                egress: Some(machine::egress::Egress::Everything(false)),
                            }),
                            names: Vec::new(),
                        })),
                    },
                ],
            }),
            inside: None,
            ended: Some(cluster::placed::Ended::Code(3)),
            on: Some("worker-1".into()),
            phase: machine::Phase::Running.into(),
            wanted: machine::Phase::Stopped.into(),
            name: "web".into(),
            labels: HashMap::from([("team".into(), "web".into())]),
            tags: Vec::new(),
            made: Some(at()),
            held_still_at_most: None,
        }
    }

    fn placed_json() -> Value {
        json!({
            "id": "mac-1",
            "shape": {
                "cpus": 2,
                "memory": 2_147_483_648_u64,
                "kind": "oci",
                "devices": [
                    {"kind": "block", "name": "boot", "disk": "dsk-1"},
                    {"kind": "net", "name": "eth0", "network": "net-1", "address": "10.0.0.2", "egress": false, "names": []},
                ],
            },
            "ended": {"code": 3},
            "on": "worker-1",
            "phase": "running",
            "wanted": "stopped",
            "name": "web",
            "labels": {"team": "web"},
            "tags": [],
            "made": "2026-11-30T01:03:12Z",
        })
    }

    #[test]
    fn a_placed_machine_is_the_spec_shape() {
        assert_eq!(answer(&placed(), "virtax.cluster.Placed"), placed_json());
    }

    #[test]
    fn a_placed_machine_reads_back() {
        assert_eq!(
            wire::<cluster::Placed>(&placed_json(), "virtax.cluster.Placed"),
            placed()
        );
    }

    #[test]
    fn a_signal_that_ended_it_is_under_ended() {
        let mut ended = placed();
        ended.ended = Some(cluster::placed::Ended::Signal("KILL".into()));
        assert_eq!(
            answer(&ended, "virtax.cluster.Placed")["ended"],
            json!({"signal": "KILL"})
        );
    }

    #[test]
    fn what_a_placed_machine_runs_is_flat_inside() {
        let mut running = placed();
        running.inside = Some(machine::Inside {
            run: Some(machine::Run {
                command: vec!["nginx".into()],
                args: Vec::new(),
                workdir: None,
                user: Some("www".into()),
                when_it_ends: Some(machine::WhenItEnds::RestartOnFailure.into()),
                ..Default::default()
            }),
            environment: Some(machine::Environment {
                env: HashMap::from([
                    (
                        "PORT".into(),
                        machine::EnvValue {
                            env_value: Some(machine::env_value::EnvValue::Value("80".into())),
                        },
                    ),
                    (
                        "KEY".into(),
                        machine::EnvValue {
                            env_value: Some(machine::env_value::EnvValue::Secret(
                                machine::SecretRef {
                                    store: "sto-1".into(),
                                    name: "key".into(),
                                },
                            )),
                        },
                    ),
                ]),
                env_from: Vec::new(),
                files: Vec::new(),
            }),
            services: Vec::new(),
        });
        let shaped = answer(&running, "virtax.cluster.Placed");
        assert_eq!(
            shaped["inside"],
            json!({
                "command": ["nginx"],
                "args": [],
                "user": "www",
                "whenItEnds": "restart-on-failure",
                "env": {"PORT": "80", "KEY": {"store": "sto-1", "name": "key"}},
                "envFrom": [],
                "files": [],
                "services": [],
            })
        );
        assert_eq!(
            wire::<cluster::Placed>(&shaped, "virtax.cluster.Placed"),
            running
        );
    }

    #[test]
    fn a_disk_has_its_size_as_a_number_and_leaves_out_what_is_unset() {
        let disk = machine::Disk {
            id: "dsk-1".into(),
            size: 10 << 30,
            ready: true,
            frozen: false,
            says: None,
            failed: None,
            name: String::new(),
            labels: HashMap::from([("team".into(), "web".into())]),
            tags: vec!["db".into()],
            made: Some(at()),
            ..Default::default()
        };
        let shaped = answer(&disk, "virtax.machine.Disk");
        assert_eq!(
            shaped,
            json!({
                "id": "dsk-1",
                "size": 10_737_418_240_u64,
                "ready": true,
                "frozen": false,
                "name": "",
                "labels": {"team": "web"},
                "tags": ["db"],
                "made": "2026-11-30T01:03:12Z",
            })
        );
        assert_eq!(wire::<machine::Disk>(&shaped, "virtax.machine.Disk"), disk);
    }

    #[test]
    fn a_time_is_rfc_3339() {
        assert_eq!(
            answer(&at(), "google.protobuf.Timestamp"),
            json!("2026-11-30T01:03:12Z")
        );
        assert_eq!(
            wire::<prost_types::Timestamp>(
                &json!("2026-11-30T01:03:12Z"),
                "google.protobuf.Timestamp"
            ),
            at()
        );
    }

    #[test]
    fn an_issuer_stands_beside_whether_it_is_the_default() {
        let got = api::issuer::GetAnswer {
            issuer: Some(cluster::IssuerSeen {
                kind: Some(cluster::issuer_seen::Kind::Ca(cluster::issuer_seen::Ca {
                    name: "inside".into(),
                    certificate: "PEM".into(),
                    days: Some(30),
                })),
            }),
            default: true,
        };
        assert_eq!(
            answer(&got, "virtax.control.issuer.GetAnswer"),
            json!({"kind": "ca", "name": "inside", "certificate": "PEM", "days": 30, "default": true})
        );
    }

    #[test]
    fn an_acme_issuer_says_its_challenges_as_a_list_only() {
        let got = api::issuer::GetAnswer {
            issuer: Some(cluster::IssuerSeen {
                kind: Some(cluster::issuer_seen::Kind::Acme(
                    cluster::issuer_seen::Acme {
                        name: "letsencrypt".into(),
                        directory: "https://acme.example/directory".into(),
                        challenge: cluster::Challenge::Dns01.into(),
                        challenges: vec![
                            cluster::Challenge::Dns01.into(),
                            cluster::Challenge::Http01.into(),
                        ],
                        ..Default::default()
                    },
                )),
            }),
            default: true,
        };
        assert_eq!(
            answer(&got, "virtax.control.issuer.GetAnswer"),
            json!({
                "kind": "acme",
                "name": "letsencrypt",
                "directory": "https://acme.example/directory",
                "challenges": ["dns-01", "http-01"],
                "default": true
            })
        );
    }

    #[test]
    fn described_stands_beside_the_other_fields() {
        let given = json!({"size": 1024, "name": "data", "labels": {"a": "b"}, "tags": ["x"]});
        let create: api::disk::CreateRequest = wire(&given, "virtax.control.disk.CreateRequest");
        assert_eq!(
            create,
            api::disk::CreateRequest {
                size: 1024,
                described: Some(machine::Described {
                    name: Some("data".into()),
                    labels: Some(machine::Labels {
                        labels: HashMap::from([("a".into(), "b".into())]),
                    }),
                    tags: Some(machine::Tags {
                        tags: vec!["x".into()],
                    }),
                }),
            }
        );
        assert_eq!(answer(&create, "virtax.control.disk.CreateRequest"), given);
        let bare: api::disk::CreateRequest =
            wire(&json!({"size": 1}), "virtax.control.disk.CreateRequest");
        assert_eq!(bare.described, None);
    }

    #[test]
    fn an_event_is_tagged_by_what_happened() {
        let event = api::cluster::Event {
            at: 7,
            time: Some(at()),
            what: Some(api::cluster::event::What::MachinePhase(
                api::cluster::MachinePhase {
                    machine: "mac-1".into(),
                    from: machine::Phase::Stopped.into(),
                    to: machine::Phase::Running.into(),
                },
            )),
        };
        let shaped = answer(&event, "virtax.control.cluster.Event");
        assert_eq!(
            shaped,
            json!({
                "at": 7,
                "time": "2026-11-30T01:03:12Z",
                "what": "machine-phase",
                "machine": "mac-1",
                "from": "stopped",
                "to": "running",
            })
        );
        assert_eq!(
            wire::<api::cluster::Event>(&shaped, "virtax.control.cluster.Event"),
            event
        );
    }

    fn member() -> cluster::Member {
        cluster::Member {
            node: Some(cluster::Learner {
                kind: Some(cluster::learner::Kind::Worker(cluster::Worker {
                    name: "worker-1".into(),
                    at: "10.0.0.1".into(),
                })),
            }),
            membership: cluster::Membership::Draining.into(),
            placement: Some(cluster::Placement::Excluded.into()),
            health: cluster::Health::Alive.into(),
            ..Default::default()
        }
    }

    #[test]
    fn a_member_is_flat_and_says_its_kind() {
        let shaped = answer(&member(), "virtax.cluster.Member");
        assert_eq!(
            shaped,
            json!({
                "kind": "worker",
                "name": "worker-1",
                "at": "10.0.0.1",
                "membership": "draining",
                "placement": "excluded",
                "health": "alive",
            })
        );
        assert_eq!(
            wire::<cluster::Member>(&shaped, "virtax.cluster.Member"),
            member()
        );
    }

    #[test]
    fn a_member_says_its_size_once_its_worker_has_said_it() {
        let sized = cluster::Member {
            cpus: Some(16),
            memory_total: Some(64 << 30),
            ..member()
        };
        let shaped = answer(&sized, "virtax.cluster.Member");
        assert_eq!(shaped["cpus"], json!(16));
        assert_eq!(shaped["memoryTotal"], json!(68_719_476_736_u64));
        assert_eq!(
            wire::<cluster::Member>(&shaped, "virtax.cluster.Member"),
            sized
        );
    }

    #[test]
    fn a_member_says_what_its_machines_may_be_given_as_a_number_or_disabled() {
        let given = |most| cluster::Member {
            memory_in_use: Some(20 << 30),
            memory_given: Some(96 << 30),
            overcommit: Some(cluster::Overcommit { most: Some(most) }),
            ..member()
        };
        let times = given(cluster::overcommit::Most::Times(2.5));
        let shaped = answer(&times, "virtax.cluster.Member");
        assert_eq!(shaped["overcommit"], json!(2.5));
        assert_eq!(shaped["memoryInUse"], json!(21_474_836_480_u64));
        assert_eq!(shaped["memoryGiven"], json!(103_079_215_104_u64));
        assert_eq!(
            wire::<cluster::Member>(&shaped, "virtax.cluster.Member"),
            times
        );
        let disabled = given(cluster::overcommit::Most::Disabled(true));
        let shaped = answer(&disabled, "virtax.cluster.Member");
        assert_eq!(shaped["overcommit"], json!("disabled"));
        assert_eq!(
            wire::<cluster::Member>(&shaped, "virtax.cluster.Member"),
            disabled
        );
    }

    #[test]
    fn a_disk_from_an_image_names_saved_credentials_or_gives_a_pair() {
        let named: api::disk::FromImageRequest = wire(
            &json!({"image": "ghcr.io/acme/api:2", "credentials": "rcr_1"}),
            "virtax.control.disk.FromImageRequest",
        );
        assert_eq!(named.credential.as_deref(), Some("rcr_1"));
        assert_eq!(named.credentials, None);
        let given: api::disk::FromImageRequest = wire(
            &json!({"image": "ghcr.io/acme/api:2", "credentials": {"username": "ci", "password": "token"}}),
            "virtax.control.disk.FromImageRequest",
        );
        assert_eq!(given.credential, None);
        assert_eq!(
            given.credentials.map(|pair| pair.username).as_deref(),
            Some("ci")
        );
    }

    #[test]
    fn a_node_answer_is_the_node_itself() {
        let control = api::cluster::NodeAnswer {
            node: Some(api::cluster::node_answer::Node::Control(cluster::Control {
                name: "control-1".into(),
                at: "10.0.0.9".into(),
                ..Default::default()
            })),
        };
        let shaped = answer(&control, "virtax.control.cluster.NodeAnswer");
        assert_eq!(
            shaped,
            json!({"kind": "control", "name": "control-1", "at": "10.0.0.9"})
        );
        assert_eq!(
            wire::<api::cluster::NodeAnswer>(&shaped, "virtax.control.cluster.NodeAnswer"),
            control
        );
        let worker = api::cluster::NodeAnswer {
            node: Some(api::cluster::node_answer::Node::Member(member())),
        };
        let shaped = answer(&worker, "virtax.control.cluster.NodeAnswer");
        assert_eq!(shaped["kind"], "worker");
        assert_eq!(
            wire::<api::cluster::NodeAnswer>(&shaped, "virtax.control.cluster.NodeAnswer"),
            worker
        );
    }

    #[test]
    fn what_a_command_writes_is_the_case_itself() {
        let exited = api::inside::Written {
            written: Some(api::inside::written::Written::Exited(api::inside::Exited {
                exited: Some(api::inside::exited::Exited::Code(3)),
            })),
        };
        assert_eq!(
            answer(&exited, "virtax.control.inside.Written"),
            json!({"exited": {"code": 3}})
        );
        let output = api::inside::Written {
            written: Some(api::inside::written::Written::Output(b"hi".to_vec())),
        };
        let shaped = answer(&output, "virtax.control.inside.Written");
        assert_eq!(shaped, json!({"output": "aGk="}));
        assert_eq!(
            wire::<api::inside::Written>(&shaped, "virtax.control.inside.Written"),
            output
        );
    }

    #[test]
    fn a_machine_is_created_from_one_flat_request() {
        let given = json!({
            "from": {"kind": "oci", "disk": "dsk-1"},
            "cpus": 2,
            "memory": 1_073_741_824,
            "most": {"cpus": 4, "memory": 2_147_483_648_u64},
            "command": ["nginx"],
            "whenItEnds": "restart-on-failure",
            "env": {"PORT": "80", "KEY": {"store": "sto-1", "name": "key"}},
            "services": [{"service": "metrics"}],
            "name": "web",
            "devices": [{
                "kind": "net",
                "name": "eth0",
                "network": "net-1",
                "egress": [{"action": "deny", "to": "10.0.0.0/8", "protocol": "tcp", "ports": [22, {"from": 8000, "to": 8100}]}],
                "names": ["db", "db.backend.internal"],
            }],
        });
        let create: api::machine::CreateRequest =
            wire(&given, "virtax.control.machine.CreateRequest");
        let Some(machine::start::From::Oci(oci)) = create.start.and_then(|start| start.from) else {
            panic!("an oci machine");
        };
        assert_eq!(oci.disk, "dsk-1");
        assert_eq!(oci.size.as_ref().map(|size| size.memory), Some(1 << 30));
        assert_eq!(
            oci.size.and_then(|size| size.most),
            Some(machine::MostGiven {
                cpus: Some(4),
                memory: Some(2 << 30)
            })
        );
        let inside = oci.inside.expect("what it runs");
        let run = inside.run.expect("its command");
        assert_eq!(run.command, vec!["nginx".to_owned()]);
        assert_eq!(
            run.when_it_ends,
            Some(machine::WhenItEnds::RestartOnFailure.into())
        );
        let env = inside.environment.expect("its variables").env;
        assert_eq!(
            env["KEY"].env_value,
            Some(machine::env_value::EnvValue::Secret(machine::SecretRef {
                store: "sto-1".into(),
                name: "key".into()
            }))
        );
        assert_eq!(inside.services[0].service, "metrics");
        assert_eq!(
            create.described.and_then(|described| described.name),
            Some("web".into())
        );
        let Some(machine::device::Kind::Net(net)) = create.devices[0].kind.clone() else {
            panic!("a net");
        };
        let Some(machine::egress::Egress::Rules(rules)) =
            net.egress.and_then(|egress| egress.egress)
        else {
            panic!("rules");
        };
        assert_eq!(rules.rules[0].action, machine::rule::Action::Deny as i32);
        assert_eq!(
            rules.rules[0].ports,
            vec![
                machine::PortOrRange {
                    port_or_range: Some(machine::port_or_range::PortOrRange::Port(22))
                },
                machine::PortOrRange {
                    port_or_range: Some(machine::port_or_range::PortOrRange::Ports(
                        machine::PortRange {
                            from: 8000,
                            to: 8100
                        }
                    ))
                },
            ]
        );
        let shaped =
            answer_to_json(&request(&given, "virtax.control.machine.CreateRequest").expect("read"));
        assert_eq!(shaped["from"], given["from"]);
        assert_eq!(shaped["env"], given["env"]);
        assert_eq!(shaped["devices"], given["devices"]);
        assert_eq!(shaped["most"], given["most"]);
    }

    #[test]
    fn a_machine_can_carry_on_from_a_point() {
        let given = json!({"from": {"point": "pnt-1", "disk": "dsk-2"}, "devices": []});
        let create: api::machine::CreateRequest =
            wire(&given, "virtax.control.machine.CreateRequest");
        assert_eq!(
            create.start.and_then(|start| start.from),
            Some(machine::start::From::Point(machine::FromPoint {
                point: "pnt-1".into(),
                disk: "dsk-2".into()
            }))
        );
        let shaped =
            answer_to_json(&request(&given, "virtax.control.machine.CreateRequest").expect("read"));
        assert_eq!(shaped, given);
    }

    #[test]
    fn egress_is_true_false_or_rules() {
        for (given, everything) in [(json!(true), true), (json!(false), false)] {
            let egress: machine::Egress = wire(&given, "virtax.machine.Egress");
            assert_eq!(
                egress.egress,
                Some(machine::egress::Egress::Everything(everything))
            );
            assert_eq!(answer(&egress, "virtax.machine.Egress"), given);
        }
    }

    #[test]
    fn a_stream_says_its_start_first() {
        let first = said(
            &json!({"machine": "mac-1", "command": ["ls"], "terminal": {"columns": 80, "rows": 24}}),
            "virtax.control.inside.ExecRequest",
            Said::First,
        )
        .expect("the start")
        .transcode_to::<api::inside::ExecRequest>()
        .expect("decodes");
        let Some(api::inside::exec_request::Request::Start(start)) = first.request else {
            panic!("the start");
        };
        assert_eq!(start.machine, "mac-1");
        let exec = start.exec.expect("the command");
        assert_eq!(exec.command, vec!["ls".to_owned()]);
        assert_eq!(exec.terminal.map(|terminal| terminal.columns), Some(80));
        for (given, typed) in [
            (
                json!({"bytes": "aGk="}),
                api::inside::typed::Typed::Bytes(b"hi".to_vec()),
            ),
            (
                json!({"resize": {"columns": 100, "rows": 30}}),
                api::inside::typed::Typed::Resize(api::inside::Resize {
                    columns: 100,
                    rows: 30,
                }),
            ),
            (
                json!({"signal": "int"}),
                api::inside::typed::Typed::Signal(api::inside::Signal::Int.into()),
            ),
            (json!({"end": true}), api::inside::typed::Typed::End(true)),
        ] {
            let later = said(&given, "virtax.control.inside.ExecRequest", Said::Later)
                .expect("typed")
                .transcode_to::<api::inside::ExecRequest>()
                .expect("decodes");
            assert_eq!(
                later.request,
                Some(api::inside::exec_request::Request::Typed(
                    api::inside::Typed { typed: Some(typed) }
                ))
            );
        }
    }

    #[test]
    fn the_console_takes_its_machine_first_then_bytes() {
        let first = said(
            &json!({"machine": "mac-1"}),
            "virtax.control.machine.ConsoleRequest",
            Said::First,
        )
        .expect("the machine")
        .transcode_to::<api::machine::ConsoleRequest>()
        .expect("decodes");
        assert_eq!(
            first.request,
            Some(api::machine::console_request::Request::Machine(
                "mac-1".into()
            ))
        );
        let later = said(
            &json!({"bytes": "aGk="}),
            "virtax.control.machine.ConsoleRequest",
            Said::Later,
        )
        .expect("a chunk")
        .transcode_to::<api::machine::ConsoleRequest>()
        .expect("decodes");
        assert_eq!(
            later.request,
            Some(api::machine::console_request::Request::Typed(
                api::machine::Chunk {
                    bytes: b"hi".to_vec()
                }
            ))
        );
    }

    #[test]
    fn a_tunnel_goes_to_a_port_or_a_socket() {
        let to_port = said(
            &json!({"machine": "mac-1", "to": {"port": 22, "address": "127.0.0.1"}}),
            "virtax.control.inside.TunnelRequest",
            Said::First,
        )
        .expect("the start");
        assert_eq!(
            answer_to_json(&to_port),
            json!({"request": "start", "machine": "mac-1", "to": {"port": 22, "address": "127.0.0.1"}})
        );
        let to_socket = said(
            &json!({"machine": "mac-1", "to": {"socket": "/run/app.sock"}}),
            "virtax.control.inside.TunnelRequest",
            Said::First,
        )
        .expect("the start")
        .transcode_to::<api::inside::TunnelRequest>()
        .expect("decodes");
        let Some(api::inside::tunnel_request::Request::Start(start)) = to_socket.request else {
            panic!("the start");
        };
        assert_eq!(
            start.to,
            Some(api::inside::tunnel_start::To::Socket(
                "/run/app.sock".into()
            ))
        );
    }

    #[test]
    fn me_is_with_a_session_or_a_key() {
        let person = cluster::Person {
            id: "per-1".into(),
            email: "a@example.com".into(),
            name: None,
        };
        for (with, said) in [
            (
                api::access::me_answer::With::Session(true),
                json!("session"),
            ),
            (
                api::access::me_answer::With::Key("kab-1".into()),
                json!("kab-1"),
            ),
        ] {
            let me = api::access::MeAnswer {
                person: Some(person.clone()),
                with: Some(with),
            };
            let shaped = answer(&me, "virtax.control.access.MeAnswer");
            assert_eq!(
                shaped,
                json!({"person": {"id": "per-1", "email": "a@example.com"}, "with": said})
            );
            assert_eq!(
                wire::<api::access::MeAnswer>(&shaped, "virtax.control.access.MeAnswer"),
                me
            );
        }
    }

    #[test]
    fn a_host_names_its_certificate_or_an_issuer() {
        let given = json!({
            "hostname": "web.example.com",
            "to": {"machine": "mac-1", "port": 80},
            "certificate": "cer-1",
            "from": ["0.0.0.0/0"],
        });
        let create: api::host::CreateRequest = wire(&given, "virtax.control.host.CreateRequest");
        assert_eq!(
            create.certificate.and_then(|choice| choice.choice),
            Some(api::host::certificate_choice::Choice::Certificate(
                "cer-1".into()
            ))
        );
        assert_eq!(
            create.from.map(|from| from.blocks),
            Some(vec!["0.0.0.0/0".to_owned()])
        );
        let issued: api::host::CreateRequest = wire(
            &json!({"hostname": "web.example.com", "certificate": {"issuer": "letsencrypt"}}),
            "virtax.control.host.CreateRequest",
        );
        assert_eq!(
            issued.certificate.and_then(|choice| choice.choice),
            Some(api::host::certificate_choice::Choice::Issuer(
                "letsencrypt".into()
            ))
        );
    }

    #[test]
    fn a_certificate_source_and_a_host_dns_are_nested() {
        let reference = |name: &str| machine::SecretRef {
            store: "sto-1".into(),
            name: name.into(),
        };
        let certificate = cluster::Certificate {
            id: "cer-1".into(),
            hostnames: vec!["web.example.com".into()],
            source: Some(cluster::certificate::Source::Secrets(
                cluster::certificate::FromSecrets {
                    certificate: Some(reference("crt")),
                    key: Some(reference("key")),
                },
            )),
            state: cluster::certificate::State::Issued.into(),
            why: None,
            expires: Some(at()),
            name: String::new(),
            labels: HashMap::new(),
            tags: Vec::new(),
            made: Some(at()),
        };
        let shaped = answer(&certificate, "virtax.cluster.Certificate");
        assert_eq!(
            shaped["source"],
            json!({"kind": "secrets", "certificate": {"store": "sto-1", "name": "crt"}, "key": {"store": "sto-1", "name": "key"}})
        );
        assert_eq!(shaped["state"], "issued");
        assert_eq!(
            wire::<cluster::Certificate>(&shaped, "virtax.cluster.Certificate"),
            certificate
        );
        let host = cluster::Host {
            id: "hst-1".into(),
            hostname: "web.example.com".into(),
            mode: cluster::Mode::Tls.into(),
            to: None,
            certificate: None,
            from: Vec::new(),
            proxy_protocol: None,
            dns: Some(cluster::host::Dns::Owner(cluster::host::ByOwner {
                addresses: vec!["192.0.2.1".into()],
            })),
            resolves: false,
            ready: false,
            name: String::new(),
            labels: HashMap::new(),
            tags: Vec::new(),
            made: None,
            wakes: false,
        };
        let shaped = answer(&host, "virtax.cluster.Host");
        assert_eq!(
            shaped["dns"],
            json!({"by": "owner", "addresses": ["192.0.2.1"]})
        );
        assert_eq!(shaped["mode"], "tls");
        assert_eq!(wire::<cluster::Host>(&shaped, "virtax.cluster.Host"), host);
    }

    #[test]
    fn a_password_is_text_or_a_secret() {
        let text: api::disk::FromImageRequest = wire(
            &json!({"image": "nginx", "credentials": {"username": "me", "password": "hunter2"}}),
            "virtax.control.disk.FromImageRequest",
        );
        assert_eq!(
            text.credentials
                .and_then(|credentials| credentials.password),
            Some(api::disk::credentials::Password::Text("hunter2".into()))
        );
        let secret: api::disk::FromImageRequest = wire(
            &json!({"image": "nginx", "credentials": {"username": "me", "password": {"store": "sto-1", "name": "pw"}}}),
            "virtax.control.disk.FromImageRequest",
        );
        let shaped = answer(&secret, "virtax.control.disk.FromImageRequest");
        assert_eq!(
            shaped["credentials"],
            json!({"username": "me", "password": {"store": "sto-1", "name": "pw"}})
        );
    }

    #[test]
    fn a_request_that_is_not_the_shape_is_refused() {
        assert_eq!(
            request(
                &json!({"machine": "mac-1", "bogus": 1}),
                "virtax.control.machine.GetRequest"
            )
            .err(),
            Some(ShapeError::Unknown("bogus".into()))
        );
        assert_eq!(
            request(
                &json!({"phase": "PHASE_RUNNING"}),
                "virtax.control.machine.ListRequest"
            )
            .err(),
            Some(ShapeError::NoSuchCase {
                field: "phase".into(),
                case: "PHASE_RUNNING".into()
            })
        );
        assert!(matches!(
            request(&json!({"size": -1}), "virtax.control.disk.CreateRequest"),
            Err(ShapeError::Wrong { .. })
        ));
        assert_eq!(
            request(&json!({}), "virtax.control.nothing.Here").err(),
            Some(ShapeError::NoSuchMessage(
                "virtax.control.nothing.Here".into()
            ))
        );
    }

    fn status(code: tonic::Code, reason: &str, name: &str, detail: Vec<u8>) -> tonic::Status {
        let details = prost::Message::encode_to_vec(&RpcStatus {
            code: code as i32,
            message: reason.into(),
            details: vec![Any {
                type_url: format!("type.googleapis.com/{name}"),
                value: detail,
            }],
        });
        tonic::Status::with_details(code, reason, details.into())
    }

    #[test]
    fn a_failure_has_its_detail_in_the_same_shape() {
        let missing = status(
            tonic::Code::NotFound,
            "no such secret",
            "virtax.machine.NoSuchSecret",
            prost::Message::encode_to_vec(&machine::NoSuchSecret {
                secret: Some(machine::SecretRef {
                    store: "sto-1".into(),
                    name: "pw".into(),
                }),
            }),
        );
        assert_eq!(
            failure(&missing).json(),
            json!({"failure": "missing", "reason": "no such secret", "secret": {"store": "sto-1", "name": "pw"}})
        );
        let phase = status(
            tonic::Code::FailedPrecondition,
            "the machine is not in a phase for this",
            "virtax.machine.WrongPhase",
            prost::Message::encode_to_vec(&machine::WrongPhase {
                phase: machine::Phase::Paused.into(),
                toward: None,
            }),
        );
        let failed = failure(&phase);
        assert_eq!(failed.class, Class::Conflict);
        assert_eq!(failed.details["phase"], "paused");
    }

    #[test]
    fn a_status_outside_the_classes_is_read_as_the_note_says() {
        for (code, class) in [
            (tonic::Code::OutOfRange, Class::Invalid),
            (tonic::Code::Unauthenticated, Class::Forbidden),
            (tonic::Code::AlreadyExists, Class::Conflict),
            (tonic::Code::Aborted, Class::Conflict),
            (tonic::Code::Unimplemented, Class::Unavailable),
        ] {
            let failed = failure(&tonic::Status::new(code, "no"));
            assert_eq!(failed.class, class);
            assert!(failed.details.is_empty());
        }
    }

    #[test]
    fn an_operation_the_api_does_not_do_yet_says_so() {
        let unsaid = failure(&tonic::Status::unimplemented(""));
        assert_eq!(unsaid.class, Class::Unavailable);
        assert_eq!(unsaid.reason, "the API does not do this yet");
        let said = failure(&tonic::Status::unimplemented(
            "moving a running machine is not built yet",
        ));
        assert_eq!(said.reason, "moving a running machine is not built yet");
    }

    fn connected() -> machine::Network {
        machine::Network {
            id: "net-1".into(),
            name: "fabric".into(),
            labels: HashMap::new(),
            tags: Vec::new(),
            made: Some(at()),
            range: Some("10.50.8.0/24".into()),
            extern_: Some(machine::ExternSeen {
                kind: Some(machine::extern_seen::Kind::Evpn(machine::EvpnSeen {
                    vni: 10042,
                    import: vec!["65000:10042".into()],
                    export: vec!["65000:10042".into(), "65000:1".into()],
                    routes: Some(machine::Routes {
                        learned: 12,
                        announced: 3,
                    }),
                    sessions: Some(machine::Sessions { up: 3, of: 4 }),
                    said: Some(at()),
                })),
            }),
        }
    }

    #[test]
    fn what_a_network_is_connected_to_is_under_its_kind() {
        let shown = answer(&connected(), "virtax.machine.Network");
        assert_eq!(
            shown["extern"],
            json!({
                "kind": "evpn",
                "evpn": {
                    "vni": 10042,
                    "import": ["65000:10042"],
                    "export": ["65000:10042", "65000:1"],
                    "routes": { "learned": 12, "announced": 3 },
                    "sessions": { "up": 3, "of": 4 },
                    "said": shown["made"],
                },
            })
        );
    }

    #[test]
    fn a_network_of_the_cluster_s_own_says_nothing_of_a_fabric() {
        let mut own = connected();
        own.extern_ = None;
        assert!(
            answer(&own, "virtax.machine.Network")
                .get("extern")
                .is_none()
        );
    }

    #[test]
    fn a_connected_network_is_asked_for_under_its_kind() {
        let asked: api::network::CreateRequest = wire(
            &json!({
                "name": "fabric",
                "range": "10.50.8.0/24",
                "extern": { "kind": "evpn", "evpn": { "vni": 10042, "import": ["65000:10042"], "export": ["65000:10042"] } },
            }),
            "virtax.control.network.CreateRequest",
        );
        assert_eq!(
            asked.extern_,
            Some(machine::Extern {
                kind: Some(machine::extern_::Kind::Evpn(machine::Evpn {
                    vni: 10042,
                    import: vec!["65000:10042".into()],
                    export: vec!["65000:10042".into()],
                })),
            })
        );
    }

    #[test]
    fn a_change_of_targets_names_only_the_lists_it_gives() {
        let asked: api::network::UpdateRequest = wire(
            &json!({ "network": "net-1", "extern": { "kind": "evpn", "evpn": { "export": ["65000:7"] } } }),
            "virtax.control.network.UpdateRequest",
        );
        assert_eq!(
            asked.extern_,
            Some(machine::ExternChange {
                kind: Some(machine::extern_change::Kind::Evpn(machine::EvpnChange {
                    import: None,
                    export: Some(machine::Targets {
                        targets: vec!["65000:7".into()]
                    }),
                })),
            })
        );
    }

    #[test]
    fn a_kind_it_does_not_know_is_refused_by_its_name() {
        let refused = request(
            &json!({ "range": "10.50.8.0/24", "extern": { "kind": "vxlan", "vxlan": {} } }),
            "virtax.control.network.CreateRequest",
        );
        assert!(refused.is_err());
    }

    #[test]
    fn a_kind_said_without_its_object_is_refused_by_what_is_missing() {
        let refused = request(
            &json!({ "range": "10.50.8.0/24", "extern": { "kind": "evpn" } }),
            "virtax.control.network.CreateRequest",
        )
        .expect_err("a kind without its object is no request");
        assert_eq!(
            refused.to_string(),
            "kind is evpn and no evpn is given beside it: the kind's own object is missing"
        );
    }

    #[test]
    fn an_object_of_a_kind_without_the_kind_is_refused_as_the_kind_missing() {
        let refused = request(
            &json!({ "range": "10.50.8.0/24", "extern": { "evpn": { "vni": 10042, "import": ["65000:1"], "export": ["65000:1"] } } }),
            "virtax.control.network.CreateRequest",
        )
        .expect_err("an object without its kind is no request");
        assert_eq!(
            refused.to_string(),
            "kind is missing: evpn is given without the kind beside it that says what it is"
        );
    }

    #[test]
    fn a_kind_this_build_does_not_know_is_written_as_unknown() {
        let mut later = connected();
        later.extern_ = Some(machine::ExternSeen { kind: None });
        assert_eq!(
            answer(&later, "virtax.machine.Network")["extern"],
            json!({ "kind": "unknown" })
        );
    }
}
