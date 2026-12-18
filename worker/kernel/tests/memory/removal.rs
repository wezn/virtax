use virtax_host_module::{
    Control, ForgetFailure, Memory, NoSuchLayer, PAGE, Region, RegionName, RemoveFailure, Storage,
};
use virtax_machine::Bytes;

use crate::common::{
    Base, PAGES, base_page, forgotten, free_memory, freeze, frozen_layer, layer, mapped, memory,
    own, quiet, read_out, removed, stamped,
};
use crate::mapping::Mapping;

#[test]
#[ignore = "needs root and the host module loaded"]
fn remove_and_forget_give_up_only_what_nothing_uses() {
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let base = Base::imported(&control, "given", PAGES);
    let nowhere = RegionName::try_from(format!("nowhere-{run}")).unwrap();
    assert!(matches!(
        control.remove(&nowhere).unwrap(),
        Err(RemoveFailure::NoSuchRegion(_))
    ));
    let missing = layer(&format!("missing-{run}"));
    assert!(matches!(
        control.forget(&missing).unwrap(),
        Err(ForgetFailure::NoSuchLayer(_))
    ));

    let name = memory(&format!("given-{run}"));
    let low = control
        .create(
            Bytes(PAGES * PAGE),
            std::slice::from_ref(&base.layer),
            &own(),
        )
        .unwrap()
        .unwrap();
    let high = control
        .create(
            Bytes(PAGES * PAGE),
            std::slice::from_ref(&base.layer),
            &own(),
        )
        .unwrap()
        .unwrap();
    control.map(&low.name, &name, Bytes(0)).unwrap().unwrap();
    control
        .map(&high.name, &name, Bytes(4 * PAGES * PAGE))
        .unwrap()
        .unwrap();
    let taken = Memory::take(&name).unwrap().unwrap();
    assert_eq!(taken.size(), Bytes(5 * PAGES * PAGE));
    let mapping = Mapping::of(taken);
    mapping.write(4 * PAGES + 1, 0x77);
    assert!(matches!(
        control.remove(&low.name).unwrap(),
        Err(RemoveFailure::RegionInUse(_))
    ));
    assert!(matches!(
        control.forget(&base.layer).unwrap(),
        Err(ForgetFailure::LayerInUse(_))
    ));
    assert!(matches!(
        control.forget(&low.chain.own).unwrap(),
        Err(ForgetFailure::LayerInUse(_))
    ));
    let handed = mapping.memory.file().try_clone().unwrap();
    drop(mapping);
    assert!(
        matches!(
            control.remove(&low.name).unwrap(),
            Err(RemoveFailure::RegionInUse(_))
        ),
        "a copy of the descriptor still has the memory"
    );
    drop(handed);
    println!(
        "virtax-try: a region whose memory a descriptor still has is in use, and so is a layer a region has under it"
    );

    assert_eq!(control.remove(&low.name).unwrap(), Ok(low.name.clone()));
    assert!(matches!(
        control.holds(&low.chain.own).unwrap(),
        Err(NoSuchLayer { .. })
    ));
    let again = Memory::take(&name).unwrap().unwrap();
    assert_eq!(
        again.size(),
        Bytes(5 * PAGES * PAGE),
        "the memory stays while a region is in it"
    );
    let mapping = Mapping::of(again);
    assert_eq!(mapping.page(4 * PAGES + 1), stamped(1, 0x77));
    drop(mapping);
    assert_eq!(control.remove(&high.name).unwrap(), Ok(high.name.clone()));
    assert!(
        Memory::take(&name).unwrap().is_err(),
        "the memory goes with its last region"
    );
    assert!(matches!(
        control.remove(&high.name).unwrap(),
        Err(RemoveFailure::NoSuchRegion(_))
    ));
    println!(
        "virtax-try: removing a region takes its own layer with it, and the memory goes with its last region"
    );

    let unmapped = control
        .create(
            Bytes(PAGES * PAGE),
            std::slice::from_ref(&base.layer),
            &own(),
        )
        .unwrap()
        .unwrap();
    assert_eq!(
        control.remove(&unmapped.name).unwrap(),
        Ok(unmapped.name.clone())
    );

    let storage = Storage::open().unwrap();
    let outgoing = storage.outgoing(&base.layer).unwrap().unwrap();
    assert_eq!(control.forget(&base.layer).unwrap(), Ok(base.layer.clone()));
    assert!(matches!(
        control.forget(&base.layer).unwrap(),
        Err(ForgetFailure::NoSuchLayer(_))
    ));
    let mut page = vec![0; PAGE as usize];
    outgoing.read(3 * PAGE, &mut page).unwrap();
    assert_eq!(
        page,
        base_page(3),
        "a layer being read out stays until it is closed"
    );
    drop(outgoing);
    std::fs::remove_file(&base.path).unwrap();
    println!(
        "virtax-try: a forgotten layer is gone by name, and lives on for whoever still reads it out"
    );
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn nothing_is_left_once_everything_is_removed() {
    let control = crate::common::open().unwrap();
    let storage = Storage::open().unwrap();
    cycle(&control, &storage, 0);
    cycle(&control, &storage, 1);
    let first = settled_free_memory();
    let mut last = first;
    for round in 2..9 {
        cycle(&control, &storage, round);
        last = settled_free_memory();
        println!(
            "virtax-try: after round {round} free memory is {} MiB",
            last >> 20
        );
    }
    println!(
        "virtax-try: 9 rounds of 4 regions of 64 MiB written, frozen, read out, received and removed: free memory {} MiB after the second, {} MiB after the last",
        first >> 20,
        last >> 20
    );
    let held = control.held().expect("the test machine can do this");
    assert_eq!(
        (held.in_memory, held.put_away, held.layers, held.regions),
        (Bytes(0), Bytes(0), 0, 0),
        "the module holds no page, no layer and no region once everything is removed"
    );
    if quiet() {
        assert!(
            last + (256 << 20) >= first,
            "free memory does not shrink by more than its noise once everything is removed"
        );
    }
}

fn cycle(control: &Control, storage: &Storage, round: u32) {
    const CYCLED: u64 = 16384;
    let run = std::process::id();
    let base = Base::imported(control, &format!("cycle{round}"), PAGES);
    let made: Vec<(Region, Mapping)> = (0..4)
        .map(|index| {
            mapped(
                control,
                CYCLED,
                std::slice::from_ref(&base.layer),
                &format!("cycle-{round}-{index}-{run}"),
            )
        })
        .collect();
    for (_, mapping) in &made {
        for index in 0..CYCLED {
            mapping.write(index, 1);
        }
    }
    let shared = frozen_layer(&freeze(control, &made[0].0));
    let out = read_out(storage, &shared);
    let received = layer(&format!("cycled-{round}-{run}"));
    control
        .receive(&received, Bytes(CYCLED * PAGE))
        .expect("the test machine can do this")
        .expect("the test machine can do this");
    let incoming = storage
        .incoming(&received)
        .expect("the test machine can do this")
        .expect("the test machine can do this");
    for (index, page) in &out {
        incoming
            .write(index * PAGE, page)
            .expect("the test machine can do this");
    }
    incoming.finish().expect("the test machine can do this");
    removed(control, made);
    forgotten(control, [&received, &shared]);
    base.forgotten(control);
}

fn settled_free_memory() -> u64 {
    if quiet() {
        let _ = std::fs::write("/proc/sys/vm/drop_caches", "3");
    }
    free_memory()
}
