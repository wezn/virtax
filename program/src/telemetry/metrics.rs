pub mod spans {
    pub const MACHINE_START: &str = "virtax.machine.start";
    pub const MACHINE_CARRY_ON: &str = "virtax.machine.carry_on";
    pub const MACHINE_STOP: &str = "virtax.machine.stop";
    pub const MACHINE_PAUSE: &str = "virtax.machine.pause";
    pub const MACHINE_RESUME: &str = "virtax.machine.resume";
    pub const MACHINE_HIBERNATE: &str = "virtax.machine.hibernate";
    pub const MACHINE_CAPTURE: &str = "virtax.machine.capture";
    pub const MACHINE_MOVE: &str = "virtax.machine.move";
    pub const MACHINE_ALTER: &str = "virtax.machine.alter";
    pub const DISK_MAKE: &str = "virtax.disk.make";
    pub const STORAGE_ORDER: &str = "virtax.storage.order";
    pub const CERTIFICATE_OBTAIN: &str = "virtax.certificate.obtain";
    pub const NODE_DRAIN: &str = "virtax.node.drain";
}

pub mod worker {
    pub const CPU_BUSY: &str = "virtax.worker.cpu.busy";
    pub const CPUS: &str = "virtax.worker.cpus";
    pub const LOAD: &str = "virtax.worker.load";
    pub const MEMORY_TOTAL: &str = "virtax.worker.memory.total";
    pub const MEMORY_IN_USE: &str = "virtax.worker.memory.in_use";
    pub const MEMORY_RECLAIMABLE: &str = "virtax.worker.memory.reclaimable";
    pub const MEMORY_PUT_AWAY: &str = "virtax.worker.memory.put_away";
    pub const MEMORY_PUT_AWAY_ROOM: &str = "virtax.worker.memory.put_away_room";
    pub const PRESSURE_CPU: &str = "virtax.worker.pressure.cpu";
    pub const PRESSURE_MEMORY: &str = "virtax.worker.pressure.memory";
    pub const PRESSURE_IO: &str = "virtax.worker.pressure.io";
    pub const SWAP_IN_BYTES: &str = "virtax.worker.swap.in.bytes";
    pub const SWAP_OUT_BYTES: &str = "virtax.worker.swap.out.bytes";
    pub const ROOT_DISK_TOTAL: &str = "virtax.worker.root_disk.total";
    pub const ROOT_DISK_AVAILABLE: &str = "virtax.worker.root_disk.available";
    pub const MACHINES: &str = "virtax.worker.machines";
    pub const VMM_START_DURATION: &str = "virtax.vmm.start.duration";
    pub const MACHINE_BEGIN_DURATION: &str = "virtax.machine.begin.duration";
    pub const IMAGE_CONVERT_DURATION: &str = "virtax.image.convert.duration";
    pub const MACHINE_OPERATION_DURATION: &str = "virtax.machine.operation.duration";
    pub const MACHINE_CALLED_OFF: &str = "virtax.machine.called_off";
}

pub mod storage {
    pub const CHUNK_FETCH_BYTES: &str = "virtax.storage.chunk.fetch.bytes";
    pub const CHUNK_FETCH_DURATION: &str = "virtax.storage.chunk.fetch.duration";
    pub const CHUNK_PUSH_BYTES: &str = "virtax.storage.chunk.push.bytes";
    pub const CHUNK_PUSH_DURATION: &str = "virtax.storage.chunk.push.duration";
    pub const VOLUMES_OPEN: &str = "virtax.storage.volumes.open";
    pub const UNPUSHED_LAYERS: &str = "virtax.storage.unpushed.layers";
    pub const WRITES_WAITING: &str = "virtax.storage.writes.waiting";
    pub const VOLUMES_WAITING: &str = "virtax.storage.volumes.waiting";
    pub const LOCAL_TOTAL: &str = "virtax.storage.local.total";
    pub const LOCAL_FREE: &str = "virtax.storage.local.free";
    pub const LOCAL_TIGHT: &str = "virtax.storage.local.tight";
    pub const CACHE_EVICTED_BYTES: &str = "virtax.storage.cache.evicted.bytes";
    /// Fetched chunks handed to their readers and not kept on the worker's
    /// disk, for the memory waiting to be kept was at its bound.
    pub const CHUNK_UNKEPT_BYTES: &str = "virtax.storage.chunk.unkept.bytes";
    /// How long a machine's write waited for its disk's log to come within
    /// its bound in the pool.
    pub const WRITE_WAIT_DURATION: &str = "virtax.storage.write.wait.duration";
}

pub mod raft {
    pub const TERM: &str = "virtax.raft.term";
    pub const IS_LEADER: &str = "virtax.raft.is_leader";
    pub const LOG_INDEX: &str = "virtax.raft.log.index";
    pub const APPLIED_INDEX: &str = "virtax.raft.applied.index";
    pub const REPLICATION_LAG: &str = "virtax.raft.replication.lag";
    pub const PROPOSALS: &str = "virtax.raft.proposals";
    pub const COPY_DIFFERED: &str = "virtax.raft.copy.differed";
    pub const COPY_BROUGHT_UP: &str = "virtax.raft.copy.brought_up";
    pub const COPY_COPIED: &str = "virtax.raft.copy.copied";
    pub const PLACES_FIRST_MISSED: &str = "virtax.raft.places.first_missed";
}

pub mod cluster {
    pub const MEMBER_STATUS: &str = "virtax.cluster.member.status";
    pub const MEMBER_MEMORY_GIVEN: &str = "virtax.cluster.member.memory.given";
    pub const MEMBER_POOL_TOTAL: &str = "virtax.cluster.member.pool.total";
    pub const MEMBER_POOL_FREE: &str = "virtax.cluster.member.pool.free";
    pub const MACHINES: &str = "virtax.cluster.machines";
    pub const MACHINES_TRANSITIONING_OLDEST: &str = "virtax.cluster.machines.transitioning.oldest";
    pub const DISKS: &str = "virtax.cluster.disks";
    pub const POINTS: &str = "virtax.cluster.points";
    pub const POOL_VOLUME: &str = "virtax.cluster.pool.volume";
    pub const CERTIFICATES: &str = "virtax.cluster.certificates";
    pub const CERTIFICATE_MIN_EXPIRY: &str = "virtax.cluster.certificate.min_expiry";
    pub const RANGE_ADDRESSES: &str = "virtax.cluster.range.addresses";
}

pub mod ingress {
    pub const CONNECTIONS_ACTIVE: &str = "virtax.ingress.connections.active";
    pub const CONNECTIONS: &str = "virtax.ingress.connections";
    pub const HTTP_REQUESTS: &str = "virtax.ingress.http.requests";
    pub const HTTP_DURATION: &str = "virtax.ingress.http.duration";
    pub const DNS_QUERIES: &str = "virtax.ingress.dns.queries";
    pub const DNS_DURATION: &str = "virtax.ingress.dns.duration";
}

pub mod rpc {
    pub const SERVER_DURATION: &str = "rpc.server.duration";
    pub const SERVER_CALL_COUNT: &str = "rpc.server.call.count";
    pub const CLIENT_DURATION: &str = "rpc.client.duration";
    pub const CLIENT_CALL_COUNT: &str = "rpc.client.call.count";
    pub const HTTP_SERVER_DURATION: &str = "http.server.request.duration";
    pub const HTTP_SERVER_COUNT: &str = "http.server.request.count";
}
