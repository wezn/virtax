use virtax_host_module::{PAGE, Pages};
use virtax_machine::Bytes;

use crate::common::{Base, base_page, forgotten, freeze, frozen_layer, mapped, pages, removed};

fn release(mapping: &crate::mapping::Mapping, first: u64, count: u64) -> u64 {
    mapping
        .memory
        .release(first, count)
        .expect("the test machine can do this")
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn a_released_range_of_a_machine_s_memory_gives_its_own_pages_back() {
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let (region, mapping) = mapped(&control, 64, &[], &format!("release-{run}"));
    for page in 0..32 {
        mapping.write(page, 0x11);
    }
    let own = region.chain.own.clone();
    assert_eq!(pages(&control.holds(&own).unwrap().unwrap()), vec![(0, 32)]);

    assert_eq!(release(&mapping, 8, 16), 16);
    assert_eq!(
        pages(&control.holds(&own).unwrap().unwrap()),
        vec![(0, 8), (24, 8)],
        "the punched pages leave the own layer"
    );
    assert_eq!(
        mapping.page(10)[100],
        0,
        "a released page reads as nothing when no layer below has it"
    );

    assert_eq!(
        release(&mapping, 31, 4),
        1,
        "a page the own layer never had costs nothing"
    );
    assert_eq!(
        pages(&control.holds(&own).unwrap().unwrap()),
        vec![(0, 8), (24, 7)]
    );

    let frozen = freeze(&control, &region);
    let shared = frozen_layer(&frozen);
    mapping.write(3, 0x22);
    assert_eq!(mapping.page(3)[100], 0x22);
    assert_eq!(release(&mapping, 3, 1), 1);
    assert_eq!(
        mapping.page(3)[100],
        0x11,
        "a released page reads as the layer below has it"
    );
    assert_eq!(
        pages(&control.holds(&shared).unwrap().unwrap()),
        vec![(0, 8), (24, 7)],
        "a frozen layer keeps what it has"
    );

    mapping.write(10, 0x33);
    assert_eq!(
        pages(&control.holds(&frozen.chain.own).unwrap().unwrap()),
        vec![(10, 1)],
        "writing a released page takes memory again"
    );
    println!(
        "virtax-try: a range of a machine's memory released gives its own pages back and leaves the layers below as they are"
    );
    removed(&control, vec![(frozen, mapping)]);
    forgotten(&control, [&shared]);
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn a_page_given_back_after_it_was_read_is_told_written_again_and_reads_as_what_the_region_shows() {
    const BELOW: u64 = 8;
    const SIZE: u64 = 16;
    let run = std::process::id();
    let control = crate::common::open().expect("the host module is loaded");
    let base = Base::imported(&control, "release-told", BELOW);
    let (region, mapping) = mapped(
        &control,
        SIZE,
        std::slice::from_ref(&base.layer),
        &format!("release-told-{run}"),
    );
    for page in 0..SIZE {
        mapping.write(page, 0x11);
    }
    let read = |into: &mut Vec<u8>| {
        control
            .read(
                &region.name,
                Pages {
                    from: Bytes(0),
                    size: Bytes(SIZE * PAGE),
                },
                into,
            )
            .expect("the module reads the region")
            .expect("the region is there")
    };
    let told = control
        .written(&region.name, Bytes(SIZE * PAGE))
        .expect("the module tells the written pages")
        .expect("the region is there");
    assert_eq!(pages(&told), vec![(0, SIZE)]);
    let mut first = vec![0u8; usize::try_from(SIZE * PAGE).expect("the test machine can do this")];
    assert_eq!(read(&mut first), []);
    assert!(first.chunks(PAGE as usize).all(|page| page[100] == 0x11));

    assert_eq!(release(&mapping, 2, 1), 1);
    assert_eq!(release(&mapping, 12, 1), 1);
    let told = control
        .written(&region.name, Bytes(SIZE * PAGE))
        .expect("the module tells the written pages")
        .expect("the region is there");
    assert_eq!(
        pages(&told),
        vec![(2, 1), (12, 1)],
        "the pages given back are told, and only they"
    );
    let mut second =
        vec![0xffu8; usize::try_from(SIZE * PAGE).expect("the test machine can do this")];
    let zeros = read(&mut second);
    assert_eq!(
        pages(&zeros),
        vec![(12, 1)],
        "a page no layer below has reads as zeros"
    );
    let page = |bytes: &[u8], index: u64| {
        let at = usize::try_from(index * PAGE).expect("the test machine can do this");
        bytes[at..at + PAGE as usize].to_vec()
    };
    assert_eq!(
        page(&second, 2),
        base_page(2),
        "a page reads as the layer below has it"
    );
    assert_eq!(
        page(&second, 2),
        mapping.page(2),
        "and as the machine sees it"
    );
    assert_eq!(mapping.page(12), vec![0u8; PAGE as usize].as_slice());
    let told = control
        .written(&region.name, Bytes(SIZE * PAGE))
        .expect("the module tells the written pages")
        .expect("the region is there");
    assert_eq!(
        pages(&told),
        vec![],
        "reading the pages back writes nothing"
    );
    println!(
        "virtax-try: pages given back after a round read them are told written again and read as the region shows them"
    );
    removed(&control, vec![(region, mapping)]);
    base.forgotten(&control);
}
