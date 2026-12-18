use serde_json::Value;
use virtax_client::shape;

/// An answer in the form `--json` prints it, shaped only when it is printed: reading the API's
/// descriptors costs more than the call itself, and a view does not need them.
pub enum Json {
    Encoded { bytes: Vec<u8>, name: String },
    Shaped(Value),
    Later(Box<dyn FnOnce() -> Value>),
}

impl Json {
    pub fn value(self) -> Value {
        match self {
            Self::Encoded { bytes, name } => shape::answer_bytes(&bytes, &name),
            Self::Shaped(value) => value,
            Self::Later(make) => make(),
        }
    }

    pub fn later(make: impl FnOnce() -> Value + 'static) -> Self {
        Self::Later(Box::new(make))
    }
}

impl From<Value> for Json {
    fn from(value: Value) -> Self {
        Self::Shaped(value)
    }
}

pub fn of<M: prost::Message>(message: &M, name: &str) -> Json {
    Json::Encoded {
        bytes: message.encode_to_vec(),
        name: name.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::failure::{Class, Failure};

    #[derive(Clone, PartialEq, prost::Message)]
    struct Stamp {
        #[prost(int64, tag = "1")]
        seconds: i64,
        #[prost(int32, tag = "2")]
        nanos: i32,
    }

    #[test]
    fn a_connected_network_is_keyed_by_its_kind_as_the_sdk_writes_it() {
        use virtax_machine::proto as model;
        let network = model::Network {
            id: "net_c".into(),
            range: Some("10.200.0.0/24".into()),
            extern_: Some(model::ExternSeen {
                kind: Some(model::extern_seen::Kind::Evpn(model::EvpnSeen {
                    vni: 10042,
                    import: vec!["65000:10042".into()],
                    export: vec!["65000:10042".into()],
                    routes: Some(model::Routes {
                        learned: 12,
                        announced: 3,
                    }),
                    sessions: Some(model::Sessions { up: 3, of: 4 }),
                    said: Some(prost_types::Timestamp {
                        seconds: 1_800_000_000,
                        nanos: 0,
                    }),
                })),
            }),
            ..Default::default()
        };
        assert_eq!(
            of(&network, "virtax.machine.Network").value()["extern"],
            serde_json::json!({
                "kind": "evpn",
                "evpn": {
                    "vni": 10042,
                    "import": ["65000:10042"],
                    "export": ["65000:10042"],
                    "routes": { "learned": 12, "announced": 3 },
                    "sessions": { "up": 3, "of": 4 },
                    "said": "2027-01-15T08:00:00Z"
                }
            })
        );
    }

    #[test]
    fn a_time_is_rfc_3339() {
        let at = Stamp {
            seconds: 1_796_000_592,
            nanos: 0,
        };
        assert_eq!(
            of(&at, "google.protobuf.Timestamp").value(),
            Value::String("2026-11-30T01:03:12Z".into())
        );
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

    #[derive(Clone, PartialEq, prost::Message)]
    struct NoSuchDisk {
        #[prost(string, tag = "1")]
        disk: String,
    }

    #[test]
    fn a_failure_keeps_its_class_reason_and_fields() {
        let detail = NoSuchDisk { disk: "d-1".into() };
        let details = prost::Message::encode_to_vec(&RpcStatus {
            code: tonic::Code::NotFound as i32,
            message: "no such disk".into(),
            details: vec![Any {
                type_url: "type.googleapis.com/virtax.machine.NoSuchDisk".into(),
                value: prost::Message::encode_to_vec(&detail),
            }],
        });
        let status =
            tonic::Status::with_details(tonic::Code::NotFound, "no such disk", details.into());
        let failure = Failure::from(status);
        assert_eq!(failure.class, Class::Missing);
        assert_eq!(
            failure.json(),
            serde_json::json!({"failure": "missing", "reason": "no such disk", "disk": "d-1"})
        );
    }

    #[test]
    fn a_failure_without_details_is_its_reason() {
        let failure = Failure::from(tonic::Status::not_found("there is no such machine"));
        assert_eq!(failure.class, Class::Missing);
        assert!(failure.details.is_empty());
        assert_eq!(failure.reason, "there is no such machine");
    }
}
