//! What the storage server answered and the machine was never told of, when
//! the link went down between the answer and its interrupt, is told once the
//! block is joined again, together with what the machine still waits on.

use super::*;

const READER: &str =
    "dd if=/dev/vda of=/dev/null bs=4k count=1 skip=4242 iflag=direct 2>/dev/null &";

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine from a vhost-user-blk disk: needs root, KVM and VIRTAX_TRY_KERNEL and VIRTAX_TRY_ROOT"]
async fn answers_the_machine_was_not_told_of_and_requests_it_still_waits_on_are_both_seen_to_when_its_block_is_joined_again()
 {
    let machine = Try::new().await;
    let (vm, mut console) = machine.booted_and_writing().await;
    let before = written(&vm, &mut console, "before").await;
    let rings = answered_untold(&machine, &vm).await;
    machine.stand_in.hold(true);
    vm.resume().expect("the machine resumes");
    type_line(&vm, READER).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    vm.pause();
    let waiting: u16 = rings
        .iter()
        .map(|ring| ring.asked(&machine).wrapping_sub(ring.answered(&machine)))
        .sum();
    assert!(waiting > 0, "the machine asked for nothing more");
    still_untold(&machine, &rings);
    println!("virtax-try: {waiting} requests still wait when the link goes down");
    let answered = answered_now(&machine, &rings);
    machine.stand_in.let_go();
    tokio::time::sleep(Duration::from_millis(500)).await;
    vm.resume()
        .expect("the block is joined again and the machine resumes");
    told_at_once(&machine, &rings, &answered).await;
    assert!(vm.lost().is_empty());
    goes_on(&vm, &mut console, before).await;
    drop_vm(vm).await;
    machine.stop.cancel();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "boots a machine from a vhost-user-blk disk: needs root, KVM and VIRTAX_TRY_KERNEL and VIRTAX_TRY_ROOT"]
async fn answers_the_machine_was_not_told_of_are_told_when_its_link_breaks_while_it_runs() {
    let machine = Try::new().await;
    let (vm, mut console) = machine.booted_and_writing().await;
    let before = written(&vm, &mut console, "before").await;
    let rings = answered_untold(&machine, &vm).await;
    vm.resume().expect("the machine resumes");
    tokio::time::sleep(Duration::from_secs(1)).await;
    still_untold(&machine, &rings);
    println!("virtax-try: the running machine still waits on answers it was not told of");
    let answered = answered_now(&machine, &rings);
    let attached = *machine
        .stand_in
        .attached
        .lock()
        .expect("the lock is not poisoned");
    machine.stand_in.let_go();
    tokio::time::timeout(Duration::from_secs(10), async {
        while *machine
            .stand_in
            .attached
            .lock()
            .expect("the lock is not poisoned")
            == attached
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the vmm asks for the block again");
    told_at_once(&machine, &rings, &answered).await;
    assert!(vm.lost().is_empty());
    goes_on(&vm, &mut console, before).await;
    drop_vm(vm).await;
    machine.stop.cancel();
}
