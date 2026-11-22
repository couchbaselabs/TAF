"""3-bucket Magma spec for continuous backup / PITR tests that give each
bucket its own continuous backup settings (location, interval, KMS key).

Each bucket matches single_bucket.continuous_backup_tests: 10 scopes x 10
collections x 1000 items = 100k docs, Magma, history retention on.
(multi_bucket.continuous_backup_tests has only 2 smaller buckets.)
"""

from BucketLib.bucket import Bucket
from collections_helper.collections_spec_constants import MetaConstants

spec = {
    # Topology
    MetaConstants.USE_SIMPLE_NAMES: False,
    MetaConstants.NUM_BUCKETS: 3,
    MetaConstants.NUM_SCOPES_PER_BUCKET: 10,
    MetaConstants.NUM_COLLECTIONS_PER_SCOPE: 10,
    MetaConstants.NUM_ITEMS_PER_COLLECTION: 1000,
    MetaConstants.REMOVE_DEFAULT_COLLECTION: False,
    MetaConstants.CREATE_COLLECTIONS_USING_MANIFEST_IMPORT: False,
    MetaConstants.LOAD_COLLECTIONS_EXPONENTIALLY: False,

    # Bucket settings
    Bucket.bucketType: Bucket.Type.MEMBASE,
    Bucket.ramQuotaMB: 100,
    Bucket.replicaNumber: Bucket.ReplicaNum.ONE,
    Bucket.replicaIndex: 1,
    Bucket.flushEnabled: Bucket.FlushBucket.DISABLED,
    Bucket.priority: Bucket.Priority.LOW,
    Bucket.conflictResolutionType: Bucket.ConflictResolution.SEQ_NO,
    Bucket.maxTTL: 0,

    # Magma is required for PITR / continuous backup
    Bucket.storageBackend: Bucket.StorageBackend.magma,
    Bucket.evictionPolicy: Bucket.EvictionPolicy.FULL_EVICTION,
    Bucket.compressionMode: Bucket.CompressionMode.PASSIVE,
    Bucket.autoCompactionDefined: "true",

    # Continuous Backup / PITR settings
    Bucket.historyRetentionSeconds: 6000,
    Bucket.historyRetentionCollectionDefault: "true",
    Bucket.continuousBackupEnabled: "true",
}
