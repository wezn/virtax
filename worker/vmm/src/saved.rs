use prost::Message;

use crate::proto::saved::State;

const MAGIC: &[u8; 8] = b"virtax-s";
pub const VERSION: u32 = 1;

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum Undecodable {
    #[error("it is not a state a vmm saved")]
    Foreign,
    #[error("it was saved in version {0} of the state, and this vmm reads only version {VERSION}")]
    Version(u32),
    #[error("it is damaged: {0}")]
    Damaged(String),
}

pub fn encode(state: &State) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(MAGIC.len() + 4 + state.encoded_len());
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&VERSION.to_le_bytes());
    state
        .encode(&mut bytes)
        .expect("a Vec grows to hold the state");
    bytes
}

pub fn decode(bytes: &[u8]) -> Result<State, Undecodable> {
    let rest = bytes.strip_prefix(MAGIC).ok_or(Undecodable::Foreign)?;
    let (version, body) = rest.split_first_chunk::<4>().ok_or(Undecodable::Foreign)?;
    let version = u32::from_le_bytes(*version);
    if version != VERSION {
        return Err(Undecodable::Version(version));
    }
    State::decode(body).map_err(|error| Undecodable::Damaged(error.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The state of a vmm of the build before, which knows no owed slots.
    #[derive(Clone, PartialEq, prost::Message)]
    struct Before {
        #[prost(uint32, tag = "2")]
        cpus: u32,
        #[prost(message, repeated, tag = "7")]
        devices: Vec<crate::proto::saved::Device>,
    }

    /// Owed slots are a field of their own in the same version: a vmm of the
    /// build before reads such a state and only does not know them, as it
    /// never did.
    #[test]
    fn a_state_with_owed_slots_is_read_by_a_build_that_knows_none() {
        let state = State {
            cpus: 2,
            owed: vec![3, 7],
            ..State::default()
        };
        let bytes = encode(&state);
        let body = &bytes[MAGIC.len() + 4..];
        assert_eq!(Before::decode(body).unwrap().cpus, 2);
        let before = Before {
            cpus: 2,
            devices: Vec::new(),
        };
        let mut old = MAGIC.to_vec();
        old.extend_from_slice(&VERSION.to_le_bytes());
        old.extend_from_slice(&before.encode_to_vec());
        assert!(decode(&old).unwrap().owed.is_empty());
    }

    #[test]
    fn a_state_reads_back_as_it_was_saved() {
        let state = State {
            cpus: 2,
            memory: 1 << 30,
            ..State::default()
        };
        assert_eq!(decode(&encode(&state)), Ok(state));
    }

    #[test]
    fn another_version_is_refused_before_it_is_read() {
        let mut bytes = encode(&State::default());
        bytes[MAGIC.len()..MAGIC.len() + 4].copy_from_slice(&(VERSION + 1).to_le_bytes());
        assert_eq!(decode(&bytes), Err(Undecodable::Version(VERSION + 1)));
        assert_eq!(decode(b"something else"), Err(Undecodable::Foreign));
    }
}
