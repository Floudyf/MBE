import json

from backend.app.services.v6_management_metrics import _availability


def test_availability_keeps_sampled_windows_separate_from_rotation_duration(tmp_path):
    samples = [
        {"started_at_unix_nano": start * 1_000_000, "completed_at_unix_nano": end * 1_000_000,
         "configured_interval_ms": 20, "configured_deadline_ms": 50,
         "result": {"accepts": accepts, "quorum": 3, "nonce": str(start),
                    "head": {"members": ["a", "b", "c", "d"]},
                    "proofs": [{"node_id": node, "accepting": index < accepts} for index, node in enumerate("abcd")]}}
        for start, end, accepts in [(0, 1, 4), (20, 22, 0), (40, 43, 2), (60, 61, 4), (80, 81, 1)]
    ]
    (tmp_path / "availability.jsonl").write_text(
        "\n".join(json.dumps(sample) for sample in samples), encoding="utf-8"
    )
    result = _availability(tmp_path, [
        {"kind": "rotate_committee", "epoch": 1, "started_at_unix_nano": 19_000_000, "completed_at_unix_nano": 48_000_000},
    ])
    assert result["sample_count"] == 5
    assert result["unsuccessful_sample_count"] == 3
    assert result["samples_with_blocking_signed_refusals"] == 3
    transition, censored = result["unsuccessful_runs"]
    assert transition["failed_sample_span_ms"] == 23
    assert transition["bracketing_sample_span_ms"] == 61
    assert transition["overlapping_rotation_epochs"] == [1]
    assert transition["recovery_observed_at_unix_nano"] == 61_000_000
    assert censored["recovery_observed_at_unix_nano"] is None
    assert censored["bracketing_sample_span_ms"] is None


def test_historical_runs_have_no_availability_samples(tmp_path):
    assert _availability(tmp_path, []) == {"status": "not_collected"}
