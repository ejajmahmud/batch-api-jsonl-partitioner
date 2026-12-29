"""CLI entrypoint for batch-api-jsonl-partitioner."""
import argparse
import json
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

from .core import BatchLimits, BatchPartitionError, build_retry_manifest, partition_batch_requests


def _demo_data() -> Dict[str, Any]:
    reqs = [
        {
            "custom_id": f"job-{i:03d}",
            "method": "POST",
            "url": "/v1/chat/completions",
            "body": {"model": "gpt-5-mini", "messages": [{"role": "user", "content": f"Classify item #{i}"}]},
        }
        for i in range(1, 6)
    ]
    plan = partition_batch_requests(reqs, BatchLimits(max_requests_per_shard=2, max_bytes_per_shard=2048))
    retry = build_retry_manifest(plan, failed_custom_ids=["job-002", "job-005"], prior_attempts={"job-002": 1})
    return {"partition_plan": plan.to_dict(), "retry_manifest": retry.to_dict()}


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog="batch-api-jsonl-partitioner",
        description="Partition batch inference requests into provider-compliant JSONL shards.",
    )
    parser.add_argument("--demo", action="store_true", help="Run built-in sharding and retry manifest demo")
    parser.add_argument("--input", type=str, help="Path to JSON file with requests, limits, and optional failed_ids")
    parser.add_argument("--json", action="store_true", help="Emit JSON output")
    args = parser.parse_args(argv)

    if args.demo:
        out = _demo_data()
        if args.json:
            print(json.dumps({"demo": True, **out}, indent=2))
        else:
            p = out["partition_plan"]
            r = out["retry_manifest"]
            print(f"shards={p['shard_count']} requests={p['total_requests']} retries={r['retry_count']}")
        return 0

    if not args.input:
        parser.error("Provide --input <path> or --demo")

    try:
        raw = json.loads(Path(args.input).read_text(encoding="utf-8"))
        if not isinstance(raw, dict) or "requests" not in raw:
            raise BatchPartitionError("Input JSON must contain a 'requests' list")
        lim = BatchLimits(**(raw.get("limits") or {}))
        plan = partition_batch_requests(
            raw["requests"],
            limits=lim,
            deduplicate=bool(raw.get("deduplicate", False)),
        )
        output: Dict[str, Any] = {"partition_plan": plan.to_dict()}
        if "failed_custom_ids" in raw:
            retry = build_retry_manifest(
                plan,
                failed_custom_ids=raw["failed_custom_ids"],
                prior_attempts=raw.get("prior_attempts"),
                max_attempts=int(raw.get("max_attempts", 3)),
                limits=lim,
            )
            output["retry_manifest"] = retry.to_dict()
    except (OSError, json.JSONDecodeError, TypeError, BatchPartitionError) as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 2

    if args.json:
        print(json.dumps(output, indent=2))
    else:
        p = output["partition_plan"]
        print(f"shards={p['shard_count']} total_requests={p['total_requests']} total_bytes={p['total_bytes']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
