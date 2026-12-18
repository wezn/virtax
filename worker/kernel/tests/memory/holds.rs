use std::fs::File;

use virtax_host_module::{NoSuchLayer, PAGE};
use virtax_machine::HostFile;

use crate::common::{base_page, forgotten, layer, mapped, pages, removed, try_directory};

#[test]
#[ignore = "needs root and the host module loaded"]
fn holds_lists_what_a_layer_has_of_its_own() {
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let path = try_directory().join(format!("virtax-sparse-{run}"));
    let file = File::create(&path).unwrap();
    for index in [0, 1, 2, 7, 20, 21] {
        std::os::unix::fs::FileExt::write_all_at(&file, &base_page(index), index * PAGE).unwrap();
    }
    file.set_len(32 * PAGE).unwrap();
    drop(file);
    let sparse = layer(&format!("sparse-{run}"));
    control
        .import(&sparse, &HostFile::from(path.clone()))
        .unwrap()
        .unwrap();
    let held = pages(&control.holds(&sparse).unwrap().unwrap());
    println!("virtax-try: a sparse file holds {held:?}");
    assert_eq!(held, vec![(0, 3), (7, 1), (20, 2)]);

    let (region, mapping) = mapped(
        &control,
        32,
        std::slice::from_ref(&sparse),
        &format!("sparse-{run}"),
    );
    assert_eq!(mapping.page(7), base_page(7));
    assert!(
        mapping.page(8).iter().all(|byte| *byte == 0),
        "a hole reads from below"
    );
    for index in [3, 4, 5, 9, 31] {
        mapping.write(index, 1);
    }
    assert_eq!(
        pages(&control.holds(&region.chain.own).unwrap().unwrap()),
        vec![(3, 3), (9, 1), (31, 1)]
    );
    assert!(matches!(
        control.holds(&layer(&format!("missing-{run}"))).unwrap(),
        Err(NoSuchLayer { .. })
    ));
    let (many, scattered) = mapped(&control, 4096, &[], &format!("many-{run}"));
    for index in (0..4096).step_by(2) {
        scattered.write(index, 1);
    }
    assert_eq!(
        control.holds(&many.chain.own).unwrap().unwrap().len(),
        2048,
        "a long answer comes back whole"
    );
    removed(&control, vec![(region, mapping), (many, scattered)]);
    forgotten(&control, [&sparse]);
    std::fs::remove_file(&path).unwrap();
}

/// A layer's runs are told whole when the heap has no room for what the
/// listing gathers: it gathers a few on the stack and copies each as it goes,
/// never answering that there is no memory.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_layers_runs_are_told_whole_when_the_heap_has_no_room_to_gather_them() {
    crate::away::test_hooks();
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let (many, scattered) = mapped(&control, 4096, &[], &format!("refused-{run}"));
    for index in (0..4096).step_by(2) {
        scattered.write(index, 1);
    }
    let gathered = pages(&control.holds(&many.chain.own).unwrap().unwrap());
    assert_eq!(gathered.len(), 2048);
    let refuse = crate::away::hook("refuse_runs_buffer");
    std::fs::write(&refuse, "1\n").expect("the module takes the test's refusal");
    let told = pages(&control.holds(&many.chain.own).unwrap().unwrap());
    let left: u32 = std::fs::read_to_string(&refuse)
        .expect("the module says its refusals left")
        .trim()
        .parse()
        .expect("a number");
    assert_eq!(left, 0, "the listing found no room on the heap");
    assert_eq!(told, gathered, "and told every run as with room");
    removed(&control, vec![(many, scattered)]);
}
