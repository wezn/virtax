use super::*;
use crate::state::State;

#[test]
fn a_state_s_rows_and_size_are_its_own_and_every_copy_is_counted_alive() {
    let mut state = State::default();
    for at in 0..3 {
        let Ok(_) = state.put::<crate::state::Networks>(virtax_machine::proto::Network {
            id: format!("net_{at}"),
            name: String::from("a network"),
            ..Default::default()
        });
    }
    assert_eq!(
        state.rows(),
        7,
        "three networks, the row of each taken, and the counter of those taken"
    );
    let encoded = u64::try_from(state.encode().len()).expect("small");
    assert_eq!(state.bytes(), encoded, "the rows and the rest as written");
    let before = State::alive();
    let copies: Vec<State> = (0..10_000).map(|_| state.clone()).collect();
    let during = State::alive();
    assert!(
        during >= before + 5_000,
        "every copy is a state alive, whatever other tests make and drop meanwhile: {before} then {during}"
    );
    drop(copies);
}

#[test]
fn a_store_says_what_it_buffers_and_journals() {
    let directory = tempfile::tempdir().expect("a directory");
    let database = fjall::Database::builder(directory.path())
        .open()
        .expect("opened");
    let space = database
        .keyspace("rows", fjall::KeyspaceCreateOptions::default)
        .expect("a keyspace");
    space.insert("key", vec![7u8; 4096]).expect("written");
    let store = Store::of(&database);
    assert!(store.buffers >= 4096, "{store:?}");
    assert!(store.journal >= 4096, "{store:?}");
}
