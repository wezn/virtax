use super::*;

/// A pool with no free segment: the guest's writes wait as soon as they
/// reach past what the layer holds in the pool (here, nothing), not at the
/// bound of what is not pushed yet, and the volume says it is waiting; once
/// segments are free the writes go on and are pushed.
#[test]
fn writes_to_a_pool_with_no_free_segment_wait_say_so_and_go_on_once_one_is_freed() {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let pool =
        Arc::new(FilePool::create(&dir.path().join("pool"), 512 * MIB, 512).expect("a pool"));
    let record = Record::range("pool-a", 0, 0, 4 * MIB);
    let size = 16 * MIB;
    record.put("v", size, &[], Some("v-0"), None);
    let engine = Engine::new(EngineConfig {
        node: NodeName::from("worker-0"),
        local: dir.path().join("worker-0"),
        pools: HashMap::from([(PoolName::from("pool-a"), pool as Arc<dyn PoolIo>)]),
        chunk: 2 * MIB,
        segment: 4 * MIB,
        cluster: record.view("worker-0"),
        pieces: virtax_storage::engine::PIECES,
    })
    .expect("an engine");
    let volume = VolumeName::from("v");
    let disk = engine.warm(&volume).expect("warm");
    let written = Arc::new(AtomicU64::new(0));
    let writing = {
        let (disk, written) = (Arc::clone(&disk), Arc::clone(&written));
        thread::spawn(move || {
            let mut model = Model::new(size);
            let mut state = 5u64;
            for _ in 0..256 {
                state = state
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                let at = (state >> 33) % (size / (256 << 10)) * (256 << 10);
                model.write(&disk, at, &pattern(state, 256 << 10));
                written.fetch_add(1, Ordering::SeqCst);
            }
            disk.flush().expect("a flush");
            model
        })
    };
    let since = Instant::now();
    while engine.waiting_volumes(Duration::from_secs(1)).is_empty() {
        assert!(
            since.elapsed() < Duration::from_secs(30),
            "the volume says it is waiting"
        );
        thread::sleep(Duration::from_millis(50));
    }
    let waiting = stats(&engine, "v-0");
    // The room check can hold the first write before the push ever asks
    // for a segment. Either signal makes the layer wait for room.
    assert!(
        waiting.pool_short || waiting.short,
        "the pool is known short: {waiting:?}"
    );
    assert!(
        waiting.end - waiting.pushed.min(waiting.end) <= 4 * MIB,
        "the writes wait before they reach past what the layer holds, not at the bound: {waiting:?}"
    );
    assert!(
        written.load(Ordering::SeqCst) < 256,
        "the guest's writes wait"
    );

    record.free("pool-a", 0, 512 * MIB, 4 * MIB);
    let model = writing
        .join()
        .expect("the writes go on once segments are free");
    settle(&engine);
    let pushed = stats(&engine, "v-0");
    assert!(
        pushed.pushed >= pushed.end,
        "the push went on once segments were free: {pushed:?}"
    );
    assert!(!pushed.pool_short && !pushed.short, "{pushed:?}");
    assert!(engine.waiting_volumes(Duration::ZERO).is_empty());
    model.check(&disk);
}
