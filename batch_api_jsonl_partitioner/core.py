"""Core dual-cap JSONL batch shard packer, validator, and retry manifest builder."""
import hashlib
import json
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence, Set


class BatchPartitionError(ValueError):
    """Raised on duplicate custom_id, invalid batch records, or oversized single records."""


@dataclass(frozen=True)
class BatchLimits:
    """Provider limits governing each JSONL shard."""

    max_requests_per_shard: int = 50_000
    max_bytes_per_shard: int = 100 * 1024 * 1024
    require_body_model: bool = True

    def __post_init__(self) -> None:
        if self.max_requests_per_shard <= 0:
            raise BatchPartitionError("max_requests_per_shard must be positive")
        if self.max_bytes_per_shard <= 0:
            raise BatchPartitionError("max_bytes_per_shard must be positive")


@dataclass(frozen=True)
class BatchShard:
    """Single JSONL shard ready for upload."""

    shard_index: int
    filename: str
    request_count: int
    byte_size: int
    sha256: str
    custom_ids: List[str]
    jsonl_content: str

    def to_dict(self, include_content: bool = False) -> Dict[str, Any]:
        out: Dict[str, Any] = {
            "shard_index": self.shard_index,
            "filename": self.filename,
            "request_count": self.request_count,
            "byte_size": self.byte_size,
            "sha256": self.sha256,
            "custom_ids": list(self.custom_ids),
        }
        if include_content:
            out["jsonl_content"] = self.jsonl_content
        return out


@dataclass(frozen=True)
class PartitionPlan:
    """Complete sharding plan across all validated batch requests."""

    total_requests: int
    total_bytes: int
    shard_count: int
    skipped_duplicates: List[str]
    shards: List[BatchShard]

    def to_dict(self, include_content: bool = False) -> Dict[str, Any]:
        return {
            "total_requests": self.total_requests,
            "total_bytes": self.total_bytes,
            "shard_count": self.shard_count,
            "skipped_duplicates": list(self.skipped_duplicates),
            "shards": [s.to_dict(include_content=include_content) for s in self.shards],
        }


@dataclass(frozen=True)
class RetryManifest:
    """Reconciled retry plan for failed or expired batch requests."""

    retry_count: int
    exhausted_ids: List[str]
    unknown_ids: List[str]
    attempts_by_id: Dict[str, int]
    retry_plan: PartitionPlan

    def to_dict(self, include_content: bool = False) -> Dict[str, Any]:
        return {
            "retry_count": self.retry_count,
            "exhausted_ids": list(self.exhausted_ids),
            "unknown_ids": list(self.unknown_ids),
            "attempts_by_id": dict(self.attempts_by_id),
            "retry_plan": self.retry_plan.to_dict(include_content=include_content),
        }


def _validate_and_serialize_record(
    record: Dict[str, Any],
    index: int,
    limits: BatchLimits,
) -> str:
    if not isinstance(record, dict):
        raise BatchPartitionError(f"Record at index {index} must be a dict")
    cid = record.get("custom_id")
    if not isinstance(cid, str) or not cid.strip():
        raise BatchPartitionError(f"Record at index {index} requires a non-empty string custom_id")
    body = record.get("body")
    if not isinstance(body, dict):
        raise BatchPartitionError(f"Record {cid!r} requires a dict 'body'")
    if limits.require_body_model and not isinstance(body.get("model"), str):
        raise BatchPartitionError(f"Record {cid!r} body requires a string 'model'")
    try:
        line = json.dumps(record, separators=(",", ":"), ensure_ascii=False)
    except TypeError as exc:
        raise BatchPartitionError(f"Record {cid!r} is not JSON serializable: {exc}") from exc
    line_bytes = len((line + "\n").encode("utf-8"))
    if line_bytes > limits.max_bytes_per_shard:
        raise BatchPartitionError(
            f"Record {cid!r} ({line_bytes} bytes) exceeds max_bytes_per_shard ({limits.max_bytes_per_shard})"
        )
    return line


def _finalize_shard(index: int, lines: List[str], ids: List[str], prefix: str) -> BatchShard:
    content = "\n".join(lines) + "\n"
    raw_bytes = content.encode("utf-8")
    return BatchShard(
        shard_index=index,
        filename=f"{prefix}_{index:04d}.jsonl",
        request_count=len(lines),
        byte_size=len(raw_bytes),
        sha256=hashlib.sha256(raw_bytes).hexdigest(),
        custom_ids=list(ids),
        jsonl_content=content,
    )


def partition_batch_requests(
    requests: Sequence[Dict[str, Any]],
    limits: Optional[BatchLimits] = None,
    deduplicate: bool = False,
    shard_prefix: str = "batch_shard",
) -> PartitionPlan:
    """Partition batch requests into provider-compliant JSONL shards."""
    if not isinstance(requests, (list, tuple)):
        raise BatchPartitionError("requests must be a sequence")
    lim = limits or BatchLimits()
    seen_ids: Set[str] = set()
    skipped_dups: List[str] = []

    shards: List[BatchShard] = []
    cur_lines: List[str] = []
    cur_ids: List[str] = []
    cur_bytes = 0
    total_bytes = 0
    total_requests = 0

    for idx, rec in enumerate(requests):
        line = _validate_and_serialize_record(rec, idx, lim)
        cid = rec["custom_id"]
        if cid in seen_ids:
            if deduplicate:
                skipped_dups.append(cid)
                continue
            raise BatchPartitionError(f"Duplicate custom_id detected: {cid!r}")
        seen_ids.add(cid)

        line_bytes = len((line + "\n").encode("utf-8"))
        would_exceed_count = len(cur_lines) >= lim.max_requests_per_shard
        would_exceed_bytes = (cur_bytes + line_bytes) > lim.max_bytes_per_shard
        if cur_lines and (would_exceed_count or would_exceed_bytes):
            shards.append(_finalize_shard(len(shards) + 1, cur_lines, cur_ids, shard_prefix))
            cur_lines = []
            cur_ids = []
            cur_bytes = 0

        cur_lines.append(line)
        cur_ids.append(cid)
        cur_bytes += line_bytes
        total_bytes += line_bytes
        total_requests += 1

    if cur_lines:
        shards.append(_finalize_shard(len(shards) + 1, cur_lines, cur_ids, shard_prefix))

    return PartitionPlan(
        total_requests=total_requests,
        total_bytes=total_bytes,
        shard_count=len(shards),
        skipped_duplicates=skipped_dups,
        shards=shards,
    )


def build_retry_manifest(
    plan: PartitionPlan,
    failed_custom_ids: Sequence[str],
    prior_attempts: Optional[Dict[str, int]] = None,
    max_attempts: int = 3,
    limits: Optional[BatchLimits] = None,
) -> RetryManifest:
    """Reconcile failed custom_ids against an existing PartitionPlan into a new retry PartitionPlan."""
    if max_attempts <= 0:
        raise BatchPartitionError("max_attempts must be positive")
    prior = dict(prior_attempts or {})
    records_by_id: Dict[str, Dict[str, Any]] = {}
    for shard in plan.shards:
        for line in shard.jsonl_content.splitlines():
            if not line.strip():
                continue
            obj = json.loads(line)
            records_by_id[obj["custom_id"]] = obj

    retry_records: List[Dict[str, Any]] = []
    exhausted_ids: List[str] = []
    unknown_ids: List[str] = []
    attempts_by_id: Dict[str, int] = {}
    seen_failed: Set[str] = set()

    for cid in failed_custom_ids:
        if cid in seen_failed:
            continue
        seen_failed.add(cid)
        if cid not in records_by_id:
            unknown_ids.append(cid)
            continue
        next_attempt = int(prior.get(cid, 1)) + 1
        if next_attempt > max_attempts:
            exhausted_ids.append(cid)
            continue
        attempts_by_id[cid] = next_attempt
        retry_records.append(records_by_id[cid])

    retry_plan = partition_batch_requests(
        retry_records,
        limits=limits,
        shard_prefix="retry_shard",
    )
    return RetryManifest(
        retry_count=len(retry_records),
        exhausted_ids=exhausted_ids,
        unknown_ids=unknown_ids,
        attempts_by_id=attempts_by_id,
        retry_plan=retry_plan,
    )
