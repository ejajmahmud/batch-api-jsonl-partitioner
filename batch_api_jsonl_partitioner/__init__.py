"""Provider-Compliant Batch API JSONL Shard Partitioner and Retry Manifest Reconciler."""
from .core import (
    BatchLimits,
    BatchPartitionError,
    BatchShard,
    PartitionPlan,
    RetryManifest,
    build_retry_manifest,
    partition_batch_requests,
)

__version__ = "0.1.0"
__all__ = [
    "BatchLimits",
    "BatchPartitionError",
    "BatchShard",
    "PartitionPlan",
    "RetryManifest",
    "build_retry_manifest",
    "partition_batch_requests",
]
