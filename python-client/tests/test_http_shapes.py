"""HTTP-shape drift verification (python-client view) over
``wire-corpus/http-shapes.json`` (repo root — the single source of truth; the
server-side parity test ``protocol::tests::http_shapes_fixture_parity``
constructs the real wire structs against it, and every client mirrors it).

Decodes the fixture's ``ClaimedSchedule`` and ``ScheduleInfo`` instances
through the pydantic wire models and requires exact camelCase field parity
with the fixture. The fixture exists because the ``ClaimedSchedule.tz`` drift
shipped undetected (fixed in 8a55d03); the WS corpus does not cover HTTP-only
shapes.
"""

import json
from pathlib import Path
from typing import Any

import httpx
import pytest
from pydantic import ValidationError

from par_rt_db.admin_models import MetricsSnapshot, SlowQueryEntry
from par_rt_db.http_client import RtDbHttpClient
from par_rt_db.wire import BatchMutateOutcome, BatchQueryOutcome, ClaimedSchedule, ScheduleInfo

_FIXTURE = Path(__file__).resolve().parents[2] / "wire-corpus" / "http-shapes.json"


def _shapes() -> dict[str, Any]:
    return json.loads(_FIXTURE.read_text(encoding="utf-8"))


def test_claimed_schedule_cron_roundtrip() -> None:
    shapes = _shapes()
    model = ClaimedSchedule.model_validate(shapes["claimedScheduleCron"])
    # The model_serializer drops None optionals, so the dump is the exact
    # camelCase wire shape.
    assert model.model_dump(by_alias=True, mode="json") == shapes["claimedScheduleCron"]


def test_claimed_schedule_oneshot_roundtrip() -> None:
    shapes = _shapes()
    model = ClaimedSchedule.model_validate(shapes["claimedScheduleOneshot"])
    dumped = model.model_dump(by_alias=True, mode="json")
    assert dumped == shapes["claimedScheduleOneshot"]
    # Strict decoders must tolerate the absent cron/tz/everyMs keys.
    assert "cron" not in dumped
    assert "tz" not in dumped
    assert "everyMs" not in dumped
    assert model.cron is None and model.tz is None and model.every_ms is None


def test_claimed_schedule_rejects_unknown_field() -> None:
    shapes = _shapes()
    bogus = dict(shapes["claimedScheduleCron"])
    bogus["bogusKey"] = 1
    with pytest.raises(ValidationError):
        ClaimedSchedule.model_validate(bogus)


def test_schedule_info_cron_roundtrip() -> None:
    shapes = _shapes()
    model = ScheduleInfo.model_validate(shapes["scheduleInfoCron"])
    assert model.model_dump(by_alias=True, mode="json") == shapes["scheduleInfoCron"]
    assert model.external is True
    assert model.missed_count == 2
    assert model.last_missed_at == 1794470300000


def test_schedule_info_minimal_roundtrip() -> None:
    fixture = _shapes()["scheduleInfoMinimal"]
    model = ScheduleInfo.model_validate(fixture)
    assert model.model_dump(by_alias=True, mode="json") == fixture
    # Absent keys decode to their defaults and stay absent on the wire.
    assert model.external is False
    assert model.missed_count == 0
    assert model.last_missed_at is None
    assert "external" not in model.model_dump(by_alias=True, mode="json")
    assert "missedCount" not in model.model_dump(by_alias=True, mode="json")
    assert "lastMissedAt" not in model.model_dump(by_alias=True, mode="json")


def test_claim_schedules_response_shape() -> None:
    shapes = _shapes()
    model = ClaimedSchedule.model_validate(shapes["claimSchedulesResponse"]["jobs"][0])
    assert model.model_dump(by_alias=True, mode="json") == shapes["claimedScheduleCron"]


def test_query_batch_slots_roundtrip() -> None:
    shapes = _shapes()
    slots = shapes["queryBatchResponse"]["results"]
    assert len(slots) == 2
    ok_slot = BatchQueryOutcome.model_validate(slots[0])
    assert ok_slot.ok is True
    assert ok_slot.result == slots[0]["result"]
    dumped = ok_slot.model_dump(by_alias=True, mode="json")
    assert dumped == slots[0]
    # The omit-when-None contract: an ok slot carries no `error` key.
    assert "error" not in dumped

    err_slot = BatchQueryOutcome.model_validate(slots[1])
    assert err_slot.ok is False
    assert err_slot.error is not None
    assert err_slot.error.code == "BAD_REQUEST"
    assert (
        BatchQueryOutcome.model_validate(slots[1]).model_dump(by_alias=True, mode="json")
        == slots[1]
    )


def test_mutate_batch_slots_roundtrip() -> None:
    shapes = _shapes()
    slots = shapes["mutateBatchResponse"]["results"]
    assert len(slots) == 2
    ok_slot = BatchMutateOutcome.model_validate(slots[0])
    assert ok_slot.ok is True
    assert ok_slot.results is not None and len(ok_slot.results) == 2
    assert ok_slot.model_dump(by_alias=True, mode="json") == slots[0]

    err_slot = BatchMutateOutcome.model_validate(slots[1])
    assert err_slot.ok is False
    assert err_slot.error is not None and err_slot.error.code == "CONFLICT"
    assert "results" not in err_slot.model_dump(by_alias=True, mode="json")


def test_query_batch_slot_rejects_unknown_field() -> None:
    bogus = dict(_shapes()["queryBatchResponse"]["results"][0])
    bogus["bogusKey"] = 1
    with pytest.raises(ValidationError):
        BatchQueryOutcome.model_validate(bogus)


def test_metrics_snapshot_reads_every_counter_the_server_sends() -> None:
    fixture = _shapes()["metricsSnapshot"]
    model = MetricsSnapshot.model_validate(fixture)
    assert model.model_dump(by_alias=True, mode="json") == fixture


def test_metrics_snapshot_ignores_a_counter_added_later() -> None:
    fixture = _shapes()["metricsSnapshot"]
    model = MetricsSnapshot.model_validate({**fixture, "laterTotal": 1})
    assert model.queries_total == fixture["queriesTotal"]


def test_slow_query_entry_shape() -> None:
    fixture = _shapes()["slowQueryEntry"]
    model = SlowQueryEntry.model_validate(fixture)
    assert model.model_dump(by_alias=True, mode="json") == fixture


def test_workflow_replies_decode() -> None:
    shapes = _shapes()

    def handler(request: httpx.Request) -> httpx.Response:
        verb = "cancel" if request.url.path.endswith("/cancel") else "signal"
        return httpx.Response(200, json=shapes[f"{verb}WorkflowResponse"])

    client = RtDbHttpClient("http://rtdb.test", "app", "t", transport=httpx.MockTransport(handler))
    assert client.cancel_workflow("w1") is True
    assert client.signal_workflow("w1", "go") is True
