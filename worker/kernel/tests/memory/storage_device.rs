use virtax_host_module::{
    CreateFailure, ForgetFailure, LayerIncomplete, NoSuchLayer, OutgoingFailure, PAGE, Storage,
};
use virtax_machine::Bytes;

use crate::common::{
    Base, PAGES, base_page, forgotten, freeze, frozen_layer, layer, mapped, own, pages, read_out,
    removed, stamped,
};

#[test]
#[ignore = "needs root and the host module loaded"]
fn a_received_layer_comes_in_through_the_storage_device() {
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let storage = Storage::open().unwrap();
    let base = Base::imported(&control, "under", PAGES);
    let received = layer(&format!("received-{run}"));
    assert_eq!(
        control.receive(&received, Bytes(PAGES * PAGE)).unwrap(),
        Ok(received.clone())
    );
    assert!(
        control
            .receive(&received, Bytes(PAGES * PAGE))
            .unwrap()
            .is_err()
    );
    assert!(
        control
            .receive(&layer(&format!("odd-{run}")), Bytes(PAGE + 1))
            .is_err()
    );
    assert_eq!(
        control
            .create(
                Bytes(PAGES * PAGE),
                &[base.layer.clone(), received.clone()],
                &own()
            )
            .unwrap(),
        Err(CreateFailure::LayerIncomplete(LayerIncomplete {
            layer: received.clone()
        })),
        "a layer cannot go under a region before all of it is there"
    );
    assert!(storage.outgoing(&received).is_err(), "nor be read out");
    assert!(matches!(
        storage.incoming(&layer(&format!("missing-{run}"))).unwrap(),
        Err(NoSuchLayer { .. })
    ));
    assert!(
        storage.incoming(&base.layer).is_err(),
        "only a received layer is written in"
    );

    let incoming = storage.incoming(&received).unwrap().unwrap();
    assert_eq!(incoming.size(), PAGES * PAGE);
    assert!(storage.incoming(&received).is_err(), "one writer at a time");
    let written = [2u64, 3, 4, 10, 63];
    let mut run_of = Vec::new();
    for index in [2u64, 3, 4] {
        run_of.extend(stamped(index, 0xd0));
    }
    incoming.write(2 * PAGE, &run_of).unwrap();
    incoming.write(10 * PAGE, &stamped(10, 0xd0)).unwrap();
    incoming.write(63 * PAGE, &stamped(63, 0xd0)).unwrap();
    assert!(
        incoming.write(64 * PAGE, &base_page(0)).is_err(),
        "nothing past its size"
    );
    assert_eq!(
        pages(&control.holds(&received).unwrap().unwrap()),
        vec![(2, 3), (10, 1), (63, 1)]
    );
    incoming.finish().unwrap();
    assert!(
        storage.incoming(&received).is_err(),
        "a whole layer takes no more pages"
    );

    let (region, mapping) = mapped(
        &control,
        PAGES,
        &[base.layer.clone(), received.clone()],
        &format!("received-{run}"),
    );
    for index in 0..PAGES {
        let wanted = if written.contains(&index) {
            stamped(index, 0xd0)
        } else {
            base_page(index)
        };
        assert_eq!(mapping.page(index), wanted, "page {index}");
    }
    println!(
        "virtax-try: {received} came in through the storage device: its pages read from it, the rest from below"
    );
    assert!(matches!(
        control.forget(&received).unwrap(),
        Err(ForgetFailure::LayerInUse(_))
    ));
    removed(&control, vec![(region, mapping)]);
    forgotten(&control, [&received]);

    let abandoned = layer(&format!("abandoned-{run}"));
    control
        .receive(&abandoned, Bytes(PAGES * PAGE))
        .unwrap()
        .unwrap();
    let incoming = storage.incoming(&abandoned).unwrap().unwrap();
    incoming.write(0, &base_page(0)).unwrap();
    drop(incoming);
    let incoming = storage.incoming(&abandoned).unwrap().unwrap();
    incoming.write(PAGE, &base_page(1)).unwrap();
    assert_eq!(
        pages(&control.holds(&abandoned).unwrap().unwrap()),
        vec![(0, 2)],
        "a writer that went away can be followed by another"
    );
    forgotten(&control, [&abandoned]);
    incoming.write(2 * PAGE, &base_page(2)).unwrap();
    drop(incoming);
    base.forgotten(&control);
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn a_layer_goes_out_through_the_storage_device_and_back_in() {
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let storage = Storage::open().unwrap();
    let base = Base::imported(&control, "out", PAGES);
    let (region, mapping) = mapped(
        &control,
        PAGES,
        std::slice::from_ref(&base.layer),
        &format!("out-{run}"),
    );
    let written = [0, 1, 5, 6, 7, 40];
    for index in written {
        mapping.write(index, 0xe0);
    }
    assert!(matches!(
        storage.outgoing(&region.chain.own).unwrap(),
        Err(OutgoingFailure::NotShared(_))
    ));
    assert!(matches!(
        storage.outgoing(&layer(&format!("missing-{run}"))).unwrap(),
        Err(OutgoingFailure::NoSuchLayer(_))
    ));
    let shared = frozen_layer(&freeze(&control, &region));
    mapping.write(5, 0xe1);
    let outgoing = storage.outgoing(&shared).unwrap().unwrap();
    let runs = outgoing.pages().unwrap();
    assert_eq!(runs, control.holds(&shared).unwrap().unwrap());
    assert_eq!(pages(&runs), vec![(0, 2), (5, 3), (40, 1)]);
    let out = read_out(&storage, &shared);
    for (index, page) in &out {
        assert_eq!(
            page,
            &stamped(*index, 0xe0),
            "page {index} as it was when frozen"
        );
    }
    let mut part = vec![0; 100];
    outgoing.read(6 * PAGE + 50, &mut part).unwrap();
    assert_eq!(part, stamped(6, 0xe0)[50..150]);
    let mut missing = vec![0; PAGE as usize];
    assert_eq!(
        outgoing
            .read(2 * PAGE, &mut missing)
            .unwrap_err()
            .raw_os_error(),
        Some(libc::ENODATA)
    );
    let from_file = read_out(&storage, &base.layer);
    assert_eq!(from_file.len() as u64, PAGES);
    assert!(
        from_file
            .iter()
            .all(|(index, page)| page == &base_page(*index))
    );
    println!(
        "virtax-try: {shared} went out through the storage device: {} pages in {} runs, as they were when frozen",
        out.len(),
        runs.len()
    );

    let back = layer(&format!("back-{run}"));
    control
        .receive(&back, Bytes(PAGES * PAGE))
        .unwrap()
        .unwrap();
    let incoming = storage.incoming(&back).unwrap().unwrap();
    for (index, page) in &out {
        incoming.write(index * PAGE, page).unwrap();
    }
    incoming.finish().unwrap();
    let (again, restored) = mapped(
        &control,
        PAGES,
        &[base.layer.clone(), back.clone()],
        &format!("back-{run}"),
    );
    for index in 0..PAGES {
        let wanted = if written.contains(&index) {
            stamped(index, 0xe0)
        } else {
            base_page(index)
        };
        assert_eq!(restored.page(index), wanted, "page {index}");
    }
    println!("virtax-try: and came back in as {back}: a region over it reads what was frozen");
    drop(outgoing);
    removed(&control, vec![(region, mapping), (again, restored)]);
    forgotten(&control, [&back, &shared]);
    base.forgotten(&control);
}
