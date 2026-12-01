"""
Ref: MB-55537, MB-74342
Builds and inspects the RSS/fragmentation memory back-pressure state of a
bucket on one KV node, using a single direct memcached connection.

kv_engine's gate (MemoryTracker::isFragmentationCritical) closes when
 - fragmentation_backpressure_enabled is true
 - ep_max_size >= fragmentation_backpressure_min_quota (MB-74342)
 - Resident (RSS) > ep_max_size
 - Scored fragmentation >= defragmenter_auto_upper_threshold.
   Once RSS > quota the score is (resident - allocated) / resident
While closed, mutations and bgfetches get ETMPFAIL (counted in
ep_fragmentation_tmp_ooms and ep_tmp_oom_errors), DCP backfills snooze and
the defragmenter runs in recovery mode (age threshold 0).
"""

import string
import time
from random import choice

from global_vars import logger
from mc_bin_client import MemcachedError
from memcacheConstants import ENGINE_PARAM_CHECKPOINT, ENGINE_PARAM_FLUSH, \
    ERR_ETMPFAIL
from memcached.helper.data_helper import MemcachedClientHelper


class FragBackpressureUtils(object):
    """
    build_rss_over_quota() is a port of the setup of kv_engine's testapp
    MemTrackingBucketTest.HighFragmentation. Fragmentation is built using
    two jemalloc size classes, so the holes in the first one are not
    refilled by the second:
     - Load class-A docs (1KB values -> 1280 bin) up to 0.7x quota
     - Delete all but one survivor per A slab (stride = regs of the bin),
       so each slab stays resident while its allocated collapses
     - Load class-B docs (4KB values -> 5120 bin) till RSS > 1.1x quota
     - Same survivor-per-slab delete on B
    Allocated is kept under 0.75x quota, so mem_used stays under the
    high_wat and the item pager never ejects the pinned values.
    Sequential mutations on one connection make consecutive docs get
    allocated from the same slab.

    Expects: Single KV node (all vbuckets active locally), couchstore
    bucket with 100MB quota and compression_mode=off
    """
    MIN_QUOTA_PARAM = "fragmentation_backpressure_min_quota"
    PROBE_KEY = "frag_backpressure_probe"
    CM_WAKE_KEY = "frag_checkpoint_recovery_wake"
    KEY_PREFIX_A = "frag_a_"
    KEY_PREFIX_B = "frag_b_"

    def __init__(self, cluster, bucket, node, bucket_util, timeout=60):
        self.log = logger.get("test")
        self.cluster = cluster
        self.bucket = bucket
        self.bucket_util = bucket_util
        self.timeout = timeout
        # Random letters keep the values incompressible, so each Blob
        # lands in the size class picked by its length
        self.value_a = "".join(choice(string.ascii_letters)
                               for _ in range(1024))
        self.value_b = "".join(choice(string.ascii_letters)
                               for _ in range(4096))
        self.client = MemcachedClientHelper.direct_client(node, bucket)
        stats = self.client.stats()
        self.quota = int(stats["ep_max_size"])
        self.orig_checkpoint_mem_ratio = stats["ep_checkpoint_memory_ratio"]

    def close(self):
        self.client.close()

    def wait_for(self, predicate, poll_interval=1.0):
        end_time = time.time() + self.timeout
        while time.time() < end_time:
            if predicate():
                return True
            time.sleep(poll_interval)
        return False

    def set_flush_param(self, key, value):
        self.client.set_param(key, str(value), ENGINE_PARAM_FLUSH)

    def restore_checkpoint_memory_ratio(self):
        self.client.set_param("checkpoint_memory_ratio",
                              self.orig_checkpoint_mem_ratio,
                              ENGINE_PARAM_CHECKPOINT)

    def arena_memory(self):
        # (resident, allocated) from a single stat snapshot
        arena_stats = self.client.stats()
        return (int(arena_stats["ep_arena_memory_resident"]),
                int(arena_stats["ep_arena_memory_allocated"]))

    @staticmethod
    def fragmentation_ratio(resident, allocated):
        return (resident - allocated) / resident \
            if resident > allocated else 0.0

    def is_rss_over_quota(self):
        # True when in the allocated < quota < resident state
        rss, alloc = self.arena_memory()
        return alloc < self.quota < rss

    def tmp_oom_counters(self):
        # (fragmentation, total) from a single stat snapshot
        oom_stats = self.client.stats()
        return (int(oom_stats["ep_fragmentation_tmp_ooms"]),
                int(oom_stats["ep_tmp_oom_errors"]))

    def log_state(self, stage):
        mem_stats = self.client.stats()
        rss = int(mem_stats["ep_arena_memory_resident"])
        alloc = int(mem_stats["ep_arena_memory_allocated"])
        frag = 100.0 * self.fragmentation_ratio(rss, alloc)
        self.log.info(
            f"{stage} :: quota={self.quota}, resident={rss}, "
            f"allocated={alloc}, frag={frag:.2f}%, "
            f"items={mem_stats['curr_items']}, "
            f"mem_used={mem_stats['mem_used']}, "
            f"high_wat={mem_stats['ep_mem_high_wat']}, "
            f"value_ejects={mem_stats['ep_num_value_ejects']}, "
            f"tmp_ooms={mem_stats['ep_tmp_oom_errors']}, "
            f"frag_tmp_ooms={mem_stats['ep_fragmentation_tmp_ooms']}")

    def gate_state(self):
        # Values the gate depends on, for failure messages
        gate_stats = self.client.stats()
        min_quota_stat = f"ep_{self.MIN_QUOTA_PARAM}"
        return (
            f"quota={self.quota}, "
            f"resident={gate_stats['ep_arena_memory_resident']}, "
            f"allocated={gate_stats['ep_arena_memory_allocated']}, "
            "fragmentation_backpressure_enabled="
            f"{gate_stats.get('ep_fragmentation_backpressure_enabled')}, "
            f"{self.MIN_QUOTA_PARAM}="
            f"{gate_stats.get(min_quota_stat, 'n/a')}, "
            "defragmenter_auto_upper_threshold="
            f"{gate_stats.get('ep_defragmenter_auto_upper_threshold')}")

    def checkpoint_memory(self):
        cm_stats = self.client.stats()
        return (int(cm_stats["ep_checkpoint_memory"])
                + int(cm_stats["ep_checkpoint_memory_pending_destruction"]))

    def recover_checkpoint_memory(self):
        # Lowering checkpoint_memory_ratio runs checkpoint memory
        # recovery to free the deleted Blobs still referenced from the
        # checkpoints. Setting the ratio does not wake the recovery task,
        # the next mutation does (and gets ETMPFAIL while checkpoint
        # memory is over the lowered quota), so wake it with a tiny doc
        # which stays out of the A/B size classes.
        # Ratio is restored once the checkpoint memory settles. Left at
        # 0.01, every later mutation gets the checkpoint-full ETMPFAIL
        # (kv_engine's testapp hides it with auto-retry on a single vb
        # bucket), which also cannot be told apart from the gate's
        # ETMPFAIL in the probes
        self.client.set_param("checkpoint_memory_ratio", "0.01",
                              ENGINE_PARAM_CHECKPOINT)
        try:
            try:
                self.client.set(self.CM_WAKE_KEY, 0, 0, "x")
            except MemcachedError as e:
                if e.status != ERR_ETMPFAIL:
                    raise
            last_seen = {"mem": None}

            def settled():
                # First call only records, so each comparison is a
                # poll_interval apart and not before the task has run
                prev_mem = last_seen["mem"]
                last_seen["mem"] = self.checkpoint_memory()
                return prev_mem is not None \
                    and last_seen["mem"] >= prev_mem

            if not self.wait_for(settled):
                self.log.warning("Checkpoint memory still dropping, "
                                 f"now at {last_seen['mem']}")
            self.log.info("Checkpoint memory after recovery: "
                          f"{last_seen['mem']}")
        finally:
            self.restore_checkpoint_memory_ratio()

    @staticmethod
    def regions_per_slab(allocator_dump, min_size):
        """
        Regions-per-slab of the smallest jemalloc bin that fits 'min_size',
        read from the 'bins:' table of the server's jemalloc dump.
        Table columns are,
          size ind allocated nmalloc (#/sec) ndalloc (#/sec) nrequests
          (#/sec) nshards curregs curslabs nonfull_slabs regs pgs util ..
        so 'size' is column 0 and 'regs' is column 13.
        Returns 0 if the table could not be parsed
        """
        in_bins = False
        for line in allocator_dump.splitlines():
            if "bins:" in line:
                # Header line, data rows follow
                in_bins = True
                continue
            if not in_bins:
                continue
            cols = line.split()
            # Skip blank / '---' / section end / non-data rows
            if len(cols) < 14 or not cols[0].isdigit():
                continue
            if int(cols[0]) >= min_size:
                return int(cols[13])
        return 0

    def delete_all_but_one_per_slab(self, key_prefix, num_keys, value_len):
        """
        Deletes every doc of the prefix except one per slab, so each slab
        stays resident. Returns the regions-per-slab used as the stride,
        so the survivors are the keys with index % stride == 0
        """
        # Stored Blob is value + ~9 bytes header. Both value lengths sit
        # on a size-class boundary, so the Blob spills into the next
        # class (1280 / 5120). +64 bumps the lookup into that class
        nregs = self.regions_per_slab(
            self.client.stats("allocator")["allocator"], value_len + 64)
        if nregs == 0:
            raise Exception("Could not parse regions-per-slab for size "
                            f"{value_len + 64}")
        self.log.info(f"Deleting all but one '{key_prefix}' doc per "
                      f"slab, regions_per_slab={nregs}")
        for index in range(num_keys):
            if index % nregs != 0:
                self.client.delete(f"{key_prefix}{index}")
        self.bucket_util._wait_for_stats_all_buckets(self.cluster,
                                                     [self.bucket])
        self.recover_checkpoint_memory()
        return nregs

    def build_rss_over_quota(self, chunk=1000):
        """
        Builds the allocated < quota < resident state (see class doc).
        Mutations are sent without retries, so a rejection raises the
        MemcachedError to the caller. Callers check the end state with
        is_rss_over_quota().
        Returns {"a_count", "a_stride", "b_count", "b_stride"}, where the
        surviving docs are '<prefix><index>' with index % stride == 0
        """
        quota = self.quota
        self.log.info("Loading class-A docs till allocated >= 0.7x quota")
        a_count = 0
        while self.arena_memory()[1] < quota * 7 // 10:
            for _ in range(chunk):
                self.client.set(f"{self.KEY_PREFIX_A}{a_count}", 0, 0,
                                self.value_a)
                a_count += 1
        self.log_state(f"Loaded {a_count} class-A docs")
        a_stride = self.delete_all_but_one_per_slab(
            self.KEY_PREFIX_A, a_count, len(self.value_a))
        self.log_state("After class-A deletes")

        self.log.info("Loading class-B docs till resident > 1.1x quota")
        b_count = 0
        rss, alloc = self.arena_memory()
        while rss <= quota * 11 // 10 and alloc < quota * 3 // 4:
            for _ in range(chunk):
                self.client.set(f"{self.KEY_PREFIX_B}{b_count}", 0, 0,
                                self.value_b)
                b_count += 1
            rss, alloc = self.arena_memory()
        self.log_state(f"Loaded {b_count} class-B docs")
        b_stride = self.delete_all_but_one_per_slab(
            self.KEY_PREFIX_B, b_count, len(self.value_b))
        self.log_state("After class-B deletes")
        return {"a_count": a_count, "a_stride": a_stride,
                "b_count": b_count, "b_stride": b_stride}

    def probe_rejected(self):
        """Single mutation, no retry. True if it got ETMPFAIL"""
        try:
            self.client.set(self.PROBE_KEY, 0, 0, self.value_a)
        except MemcachedError as e:
            if e.status == ERR_ETMPFAIL:
                return True
            raise
        return False

    def bgfetch_rejected(self, key):
        """
        Evicts the key's value, then reads it back so the read needs a
        bgfetch. True if the read got ETMPFAIL.
        Key must be persisted, else the eviction is refused
        """
        self.client.evict_key(key)
        try:
            self.client.get(key)
        except MemcachedError as e:
            if e.status == ERR_ETMPFAIL:
                return True
            raise
        return False
