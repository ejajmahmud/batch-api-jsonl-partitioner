import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from batch_api_jsonl_partitioner import (
    BatchLimits,
    BatchPartitionError,
    build_retry_manifest,
    partition_batch_requests,
)
from batch_api_jsonl_partitioner.cli import main


class TestBatchApiJsonlPartitioner(unittest.TestCase):
    def _make_req(self, cid, text="hello"):
        return {
            "custom_id": cid,
            "method": "POST",
            "url": "/v1/responses",
            "body": {"model": "gpt-5-mini", "input": text},
        }

    def test_splits_by_request_count_and_byte_limits(self):
        reqs = [self._make_req(f"id-{i}", text="x" * 80) for i in range(5)]
        plan = partition_batch_requests(reqs, BatchLimits(max_requests_per_shard=4, max_bytes_per_shard=380))
        self.assertGreaterEqual(plan.shard_count, 3)
        self.assertEqual(plan.total_requests, 5)
        for s in plan.shards:
            self.assertLessEqual(s.request_count, 4)
            self.assertLessEqual(s.byte_size, 380)
            self.assertEqual(len(s.sha256), 64)

    def test_rejects_or_deduplicates_duplicate_custom_ids(self):
        reqs = [self._make_req("dup-1"), self._make_req("dup-1"), self._make_req("ok-2")]
        with self.assertRaises(BatchPartitionError):
            partition_batch_requests(reqs)
        dedup_plan = partition_batch_requests(reqs, deduplicate=True)
        self.assertEqual(dedup_plan.total_requests, 2)
        self.assertEqual(dedup_plan.skipped_duplicates, ["dup-1"])

    def test_rejects_oversized_single_record(self):
        reqs = [self._make_req("huge", text="z" * 500)]
        with self.assertRaises(BatchPartitionError):
            partition_batch_requests(reqs, BatchLimits(max_bytes_per_shard=200))

    def test_build_retry_manifest_tracks_attempts_and_exhaustion(self):
        reqs = [self._make_req("a"), self._make_req("b"), self._make_req("c")]
        plan = partition_batch_requests(reqs, BatchLimits(max_requests_per_shard=2))
        retry = build_retry_manifest(
            plan,
            failed_custom_ids=["a", "c", "missing-id"],
            prior_attempts={"a": 1, "c": 3},
            max_attempts=3,
        )
        self.assertEqual(retry.retry_count, 1)
        self.assertEqual(retry.exhausted_ids, ["c"])
        self.assertEqual(retry.unknown_ids, ["missing-id"])
        self.assertEqual(retry.attempts_by_id, {"a": 2})

    def test_empty_requests_produces_zero_shards(self):
        plan = partition_batch_requests([])
        self.assertEqual(plan.shard_count, 0)
        self.assertEqual(plan.total_requests, 0)

    def test_cli_demo_and_input_file(self):
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = main(["--demo", "--json"])
        self.assertEqual(rc, 0)
        demo_out = json.loads(buf.getvalue())
        self.assertEqual(demo_out["partition_plan"]["shard_count"], 3)
        self.assertEqual(demo_out["retry_manifest"]["retry_count"], 2)

        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "batch.json"
            p.write_text(
                json.dumps({
                    "requests": [self._make_req("r1"), self._make_req("r2")],
                    "limits": {"max_requests_per_shard": 1, "max_bytes_per_shard": 2048},
                    "failed_custom_ids": ["r2"],
                }),
                encoding="utf-8",
            )
            out = io.StringIO()
            with redirect_stdout(out):
                rc2 = main(["--input", str(p), "--json"])
            self.assertEqual(rc2, 0)
            parsed = json.loads(out.getvalue())
            self.assertEqual(parsed["partition_plan"]["shard_count"], 2)
            self.assertEqual(parsed["retry_manifest"]["retry_count"], 1)


if __name__ == "__main__":
    unittest.main()
