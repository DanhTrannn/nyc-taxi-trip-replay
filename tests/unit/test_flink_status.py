import pytest

from scripts.flink_status import (
    classify,
    metric_deltas,
    metrics,
    snapshot as observe_job,
    stalled_source_subtasks,
)


def snapshot(out, lag=0, watermark=100, attempt=0, state="RUNNING"):
    return {
        "job_state": state,
        "subtasks": [
            {
                "vertex": "source",
                "subtask": 0,
                "attempt": attempt,
                "source": True,
                "window": False,
                "metrics": {"numRecordsOut": out, "pendingRecords": lag},
            },
            {
                "vertex": "window",
                "subtask": 0,
                "attempt": attempt,
                "source": False,
                "window": True,
                "metrics": {"currentInputWatermark": watermark},
            },
        ],
    }


@pytest.mark.parametrize(
    ("after", "expected"),
    [
        (snapshot(0, state="FAILED"), "job_stopped"),
        (snapshot(0, state="RESTARTING"), "job_transitioning"),
        (snapshot(5, lag=3), "kafka_backlog_without_source_progress"),
        (snapshot(5), "waiting_for_input_no_observed_kafka_backlog"),
        (snapshot(5, lag=None), "no_source_progress_backlog_unknown"),
        (snapshot(6), "input_advancing_without_watermark"),
        (snapshot(6, watermark=None), "input_advancing_watermark_unavailable"),
        (snapshot(5, watermark=101), "watermark_advancing"),
        (snapshot(0, attempt=1), "insufficient_data_or_attempt_changed"),
        (snapshot(4), "insufficient_data_or_attempt_changed"),
    ],
)
def test_classify(after, expected):
    assert classify(snapshot(5), after) == expected


def test_one_stalled_subtask_is_reported_while_another_advances():
    before, after = snapshot(10), snapshot(10, lag=8, watermark=101)
    before["subtasks"].append(dict(snapshot(20)["subtasks"][0], subtask=1))
    after["subtasks"].append(dict(snapshot(24)["subtasks"][0], subtask=1))
    sources = [row for row in after["subtasks"] if row["source"]]
    assert classify(before, after) == "kafka_backlog_without_source_progress"
    assert stalled_source_subtasks(before, sources) == [
        {"vertex": "source", "subtask": 0, "pending_records": 8}
    ]


def test_snapshot_reads_clickhouse_writer_metrics():
    base = "/jobs/test/vertices/writer"
    endpoint = base + "/subtasks/0/metrics"
    responses = {
        "/jobs/test": {
            "state": "RUNNING",
            "vertices": [{"id": "writer", "name": "write-wiki-events"}],
        },
        "/jobs/test/checkpoints": {},
        "/jobs/test/metrics": [],
        base: {"subtasks": [{"subtask": 0, "attempt": 0}]},
        endpoint: [
            {"id": "writer.clickhouse_retries"},
            {"id": "writer.clickhouse_inserts"},
            {"id": "writer.clickhouse_insert_time_us"},
        ],
        endpoint + "?get=writer.clickhouse_insert_time_us%2C"
        "writer.clickhouse_inserts%2Cwriter.clickhouse_retries": [
            {"id": "writer.clickhouse_retries", "value": "2"},
            {"id": "writer.clickhouse_inserts", "value": "3"},
            {"id": "writer.clickhouse_insert_time_us", "value": "12500"},
        ],
    }
    result = observe_job(responses.__getitem__, "test")
    assert result["subtasks"][0]["metrics"]["clickhouse_retries"] == 2
    assert result["subtasks"][0]["metrics"]["clickhouse_inserts"] == 3
    assert result["subtasks"][0]["metrics"]["clickhouse_insert_time_us"] == 12500


@pytest.mark.parametrize(("attempt", "expected"), [(0, 1), (1, None)])
def test_first_future_count_only_uses_a_matching_attempt(attempt, expected):
    before = snapshot(5)
    after = snapshot(6, attempt=attempt)["subtasks"]
    after[0]["metrics"]["future_events"] = 1
    assert metric_deltas(before, after, "future_events", first_observation_from_zero=True) == [
        expected,
        None,
    ]


def test_metrics_distinguishes_explicit_zero_from_a_missing_counter():
    entries = [{"id": "filter.invalid_events", "value": "0"}]
    assert metrics(lambda _path: entries, "/metrics", ("invalid_events", "filtered_events")) == {
        "invalid_events": [0],
        "filtered_events": [],
    }
