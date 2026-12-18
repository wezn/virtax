use virtax_host_module::{
    CreateFailure, ExportFailure, FreezeFailure, LayerExists, Memory, NoSuchLayer, NoSuchRegion,
    PAGE, RegionName, Under,
};
use virtax_machine::{Bytes, HostFile};

use crate::common::{
    Base, PAGES, base_page, forgotten, freeze, frozen_layer, layer, mapped, memory, own, pages,
    removed, stamped, try_directory,
};
use crate::mapping::Mapping;

#[test]
#[ignore = "needs root and the host module loaded"]
fn layers_share_reads_and_keep_writes_apart() {
    let directory = try_directory();
    let run = std::process::id();
    let base_path = directory.join(format!("virtax-base-{run}"));
    let base: Vec<u8> = (0..PAGES).flat_map(base_page).collect();
    std::fs::write(&base_path, &base).unwrap();
    let control = crate::common::open().unwrap();

    let base_layer = layer(&format!("base-{run}"));
    let base_file = HostFile::from(base_path.clone());
    assert_eq!(
        control.import(&base_layer, &base_file).unwrap(),
        Ok(base_layer.clone())
    );
    assert!(control.import(&base_layer, &base_file).unwrap().is_err());
    let missing = layer(&format!("missing-{run}"));
    assert_eq!(
        control
            .create(
                Bytes(PAGES * PAGE),
                &[base_layer.clone(), missing.clone()],
                &own()
            )
            .unwrap(),
        Err(CreateFailure::NoSuchLayer(NoSuchLayer {
            layer: missing.clone()
        }))
    );

    assert_eq!(
        control
            .create(
                Bytes(PAGES * PAGE),
                std::slice::from_ref(&base_layer),
                &base_layer
            )
            .unwrap(),
        Err(CreateFailure::LayerExists(LayerExists {
            layer: base_layer.clone()
        })),
        "the own layer's name is no other layer's"
    );
    let first_own = own();
    let first = control
        .create(
            Bytes(PAGES * PAGE),
            std::slice::from_ref(&base_layer),
            &first_own,
        )
        .unwrap()
        .unwrap();
    assert_eq!(first.chain.under, vec![Under::Provided(base_layer.clone())]);
    assert_eq!(
        first.chain.own, first_own,
        "the own layer has the name given"
    );
    println!(
        "virtax-try: region {} is {} over {}",
        first.name, first.chain.own, base_layer
    );
    let first_memory = memory(&format!("first-{run}"));
    assert!(
        control
            .map(&first.name, &first_memory, Bytes(0))
            .unwrap()
            .is_ok()
    );
    let nowhere = RegionName::try_from(format!("nowhere-{run}")).unwrap();
    assert!(
        control
            .map(&nowhere, &first_memory, Bytes(0))
            .unwrap()
            .is_err()
    );
    assert!(
        Memory::take(&memory(&format!("unmade-{run}")))
            .unwrap()
            .is_err()
    );

    let mapping = Mapping::of(Memory::take(&first_memory).unwrap().unwrap());
    for index in 0..PAGES {
        assert_eq!(
            mapping.page(index),
            base_page(index),
            "page {index} reads from the base"
        );
    }
    assert_eq!(
        control.written(&first.name, first.size).unwrap().unwrap(),
        vec![]
    );
    println!("virtax-try: all {PAGES} pages read from the base, and none is written");

    let (second, other) = mapped(
        &control,
        PAGES,
        std::slice::from_ref(&base_layer),
        &format!("second-{run}"),
    );
    let shared_frame = mapping.frame(3);
    assert_ne!(shared_frame, 0, "pagemap shows frames only to root");
    assert_eq!(shared_frame, other.frame(3));
    println!(
        "virtax-try: before writing, page 3 of both regions is the one frame {shared_frame:#x}"
    );

    for index in [3, 4, 10] {
        mapping.write(index, 0xee);
    }
    for index in 0..PAGES {
        let wanted = if [3, 4, 10].contains(&index) {
            stamped(index, 0xee)
        } else {
            base_page(index)
        };
        assert_eq!(mapping.page(index), wanted, "page {index}");
        assert_eq!(
            other.page(index),
            base_page(index),
            "the other region's page {index}"
        );
    }
    assert_ne!(mapping.frame(3), other.frame(3));
    assert_eq!(other.frame(3), shared_frame);
    assert_eq!(mapping.frame(5), other.frame(5));
    println!(
        "virtax-try: after writing, page 3 is frame {:#x} here and still {:#x} in the other region; page 5 is shared as {:#x}",
        mapping.frame(3),
        other.frame(3),
        mapping.frame(5)
    );
    assert_eq!(
        std::fs::read(&base_path).unwrap(),
        base,
        "the base file never changes"
    );
    println!("virtax-try: the base file is unchanged");

    let written = pages(&control.written(&first.name, first.size).unwrap().unwrap());
    assert_eq!(written, vec![(3, 2), (10, 1)]);
    println!("virtax-try: written says pages (first, count) {written:?}");
    assert_eq!(
        control.written(&first.name, first.size).unwrap().unwrap(),
        vec![]
    );
    mapping.write(10, 0xdd);
    mapping.write(11, 0xdd);
    let written = pages(&control.written(&first.name, first.size).unwrap().unwrap());
    assert_eq!(written, vec![(10, 2)]);
    println!("virtax-try: asked again it says nothing, and after two more writes {written:?}");

    assert_eq!(
        control.freeze(&first.name, &base_layer).unwrap(),
        Err(FreezeFailure::LayerExists(LayerExists {
            layer: base_layer.clone()
        })),
        "the new own layer's name is no other layer's"
    );
    assert_eq!(
        control.freeze(&nowhere, &own()).unwrap(),
        Err(FreezeFailure::NoSuchRegion(NoSuchRegion {
            region: nowhere.clone()
        }))
    );
    let frozen = freeze(&control, &first);
    let shared = first.chain.own.clone();
    assert_eq!(
        frozen.chain.under,
        vec![
            Under::Provided(base_layer.clone()),
            Under::Shared(shared.clone())
        ]
    );
    mapping.write(20, 0xcc);
    mapping.write(3, 0xcc);
    assert_eq!(mapping.page(20)[100], 0xcc);
    assert_eq!(mapping.page(4)[100], 0xee);
    assert_eq!(
        pages(&control.written(&first.name, first.size).unwrap().unwrap()),
        vec![(3, 1), (20, 1)]
    );
    println!(
        "virtax-try: frozen: {} is shared now, writes go to {}",
        shared, frozen.chain.own
    );

    let exported_path = directory.join(format!("virtax-snapshot-{run}"));
    let exported = HostFile::from(exported_path.clone());
    assert_eq!(
        control.export(&shared, &exported).unwrap(),
        Ok(shared.clone())
    );
    assert!(matches!(
        control.export(&frozen.chain.own, &exported).unwrap(),
        Err(ExportFailure::NotShared(_))
    ));
    assert!(matches!(
        control.export(&missing, &exported).unwrap(),
        Err(ExportFailure::NoSuchLayer(_))
    ));
    let snapshot = layer(&format!("snapshot-{run}"));
    control.import(&snapshot, &exported).unwrap().unwrap();
    let (third, restored) = mapped(
        &control,
        PAGES,
        &[base_layer.clone(), snapshot.clone()],
        &format!("third-{run}"),
    );
    for index in 0..PAGES {
        let wanted = match index {
            3 | 4 => stamped(index, 0xee),
            10 | 11 => stamped(index, 0xdd),
            _ => base_page(index),
        };
        assert_eq!(restored.page(index), wanted, "restored page {index}");
    }
    println!(
        "virtax-try: exported {} to a file of {} bytes, imported it as {} over the base: it reads what was written before the freeze",
        shared,
        std::fs::metadata(&exported_path).unwrap().len(),
        snapshot
    );

    let (empty, blank) = mapped(&control, 4, &[], &format!("empty-{run}"));
    assert!(blank.page(1).iter().all(|byte| *byte == 0));
    blank.write(1, 7);
    assert_eq!(blank.page(1)[100], 7);
    println!("virtax-try: a region over nothing starts empty");

    removed(
        &control,
        vec![
            (first, mapping),
            (second, other),
            (third, restored),
            (empty, blank),
        ],
    );
    forgotten(&control, [&snapshot, &shared, &base_layer]);
    std::fs::remove_file(&base_path).unwrap();
    std::fs::remove_file(&exported_path).unwrap();
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn chains_three_and_four_deep_read_through_every_layer() {
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let base = Base::imported(&control, "deep", PAGES);
    let (first, writes) = mapped(
        &control,
        PAGES,
        std::slice::from_ref(&base.layer),
        &format!("deep-a-{run}"),
    );
    writes.write(1, 0xa1);
    writes.write(2, 0xa1);
    let a = frozen_layer(&freeze(&control, &first));
    removed(&control, vec![(first, writes)]);

    let (second, writes) = mapped(
        &control,
        PAGES,
        &[base.layer.clone(), a.clone()],
        &format!("deep-b-{run}"),
    );
    assert_eq!(writes.page(1), stamped(1, 0xa1));
    writes.write(2, 0xb2);
    writes.write(3, 0xb2);
    let frozen = freeze(&control, &second);
    assert_eq!(frozen.chain.under.len(), 3);
    let b = frozen_layer(&frozen);
    writes.write(4, 0xb4);
    let c = frozen_layer(&freeze(&control, &second));

    let over = [base.layer.clone(), a.clone(), b.clone(), c.clone()];
    let (third, reads) = mapped(&control, PAGES, &over, &format!("deep-c-{run}"));
    assert_eq!(third.chain.under.len(), 4);
    for index in 0..PAGES {
        let wanted = match index {
            1 => stamped(1, 0xa1),
            2 => stamped(2, 0xb2),
            3 => stamped(3, 0xb2),
            4 => stamped(4, 0xb4),
            _ => base_page(index),
        };
        assert_eq!(
            reads.page(index),
            wanted,
            "page {index} of a region 5 layers deep"
        );
    }
    reads.write(2, 0xc2);
    assert_eq!(reads.page(2), stamped(2, 0xc2));
    assert_eq!(
        writes.page(2),
        stamped(2, 0xb2),
        "a write stays in its own region"
    );
    assert_eq!(
        pages(&control.holds(&b).unwrap().unwrap()),
        vec![(2, 2)],
        "a shared layer holds only what was written into it"
    );
    assert_eq!(pages(&control.holds(&c).unwrap().unwrap()), vec![(4, 1)]);
    assert_eq!(
        pages(&control.holds(&third.chain.own).unwrap().unwrap()),
        vec![(2, 1)]
    );
    println!(
        "virtax-try: a region over base, {a}, {b} and {c} reads each page from the highest layer that has it"
    );

    let (fourth, mut fifth) = (
        mapped(
            &control,
            PAGES,
            &[base.layer.clone(), a.clone()],
            &format!("deep-d-{run}"),
        ),
        mapped(
            &control,
            PAGES,
            &[base.layer.clone(), a.clone(), b.clone()],
            &format!("deep-e-{run}"),
        ),
    );
    assert_eq!(fourth.1.page(2), stamped(2, 0xa1));
    assert_eq!(fifth.1.page(2), stamped(2, 0xb2));
    fifth.1.write(5, 0xe5);
    fifth.0 = freeze(&control, &fifth.0);
    let e = frozen_layer(&fifth.0);
    removed(
        &control,
        vec![(third, reads), fourth, fifth, (second, writes)],
    );
    forgotten(&control, [&e, &c, &b, &a]);
    base.forgotten(&control);
}
