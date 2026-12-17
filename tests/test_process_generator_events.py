"""Post-processing sub-steps announce a running event before they execute, not after
they finish.
"""
import sys
import json
import pytest

import pifitness.activities.smoothing as sm
import pifitness.activities.router
from pifitness.activities.schemas import ProcessActivityRequest

router_module = sys.modules["pifitness.activities.router"]


# ---------------------------------------------------------------------------
# 1. Real generator: start marker yielded BEFORE the sub-step runs
# ---------------------------------------------------------------------------

# VERIFIED: Regression — activity_post_processing_steps yields start marker before executing step function
@pytest.mark.regression
def test_post_processing_steps_yields_marker_before_execution(monkeypatch):
    """activity_post_processing_steps yields each sub-step's start marker before the
    sub-step runs and its terminal result after it.
    """
    executed = []
    monkeypatch.setattr(sm, 'insert_heartrate_for_activity',
                        lambda aid: executed.append(('insert_heartrate', aid)))

    gen = sm.activity_post_processing_steps(123)
    try:
        marker = next(gen)
        # Marker for the FIRST sub-step arrives before any sub-step ran.
        assert marker == ('insert_heartrate', None, None)
        assert executed == [], "start marker must be yielded before the sub-step executes"

        terminal = next(gen)
        step_id, ms, error = terminal
        assert step_id == 'insert_heartrate'
        assert error is None
        assert isinstance(ms, int) and ms >= 0
        # Terminal arrives only AFTER execution.
        assert executed == [('insert_heartrate', 123)]
    finally:
        gen.close()


# ---------------------------------------------------------------------------
# 2. process_generator: running event emitted before the sub-step executes
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_process_generator_yields_step_without_name_error(monkeypatch):
    """process_generator imports and executes run_step without NameError."""
    monkeypatch.setattr(router_module, "ultimate_task_executioner", lambda **kwargs: [{"status": "success"}])
    req = ProcessActivityRequest(mode="last_run", music="no_music")
    gen = router_module.process_generator(req)
    try:
        first_line = next(gen)
        start_event = json.loads(first_line)
        assert start_event["step_id"] == "sync_activities"
        assert start_event["status"] == "running"

        second_line = next(gen)
        step_result = json.loads(second_line)
        assert step_result["step_id"] == "sync_activities"
        assert step_result["status"] == "complete"
    finally:
        gen.close()


@pytest.mark.unit
def test_process_generator_passes_aid_for_undownloaded_newest_activity(monkeypatch):
    """sync_details receives aid=<resolved_id> when the newest run is not downloaded yet."""
    calls = []

    def fake_ute(**kwargs):
        calls.append(kwargs)
        return []

    monkeypatch.setattr(router_module, "ultimate_task_executioner", fake_ute)
    monkeypatch.setattr(router_module, "_resolve_activity_id", lambda _t: 25425218149)
    monkeypatch.setattr(router_module, "get_activity_by_id", lambda aid: {"activity_id": aid, "is_downloaded": False})
    monkeypatch.setattr(router_module, "one_sql_result", lambda *a, **kw: 5004.7)

    req = ProcessActivityRequest(mode="last_run", music="no_music")
    gen = router_module.process_generator(req)
    try:
        # Advance through sync_activities (2 events) and sync_details (2 events)
        for _ in range(4):
            next(gen)
    finally:
        gen.close()

    assert len(calls) >= 2
    assert calls[0] == {"force_task_id": 4}
    assert calls[1] == {"force_task_id": 19, "aid": 25425218149}


@pytest.mark.unit
def test_run_postprocess_task_passes_aid_for_undownloaded_activity(monkeypatch):
    """_run_postprocess_task passes aid=activity_id to Task 19 when not downloaded."""
    ute_calls = []
    post_calls = []

    monkeypatch.setattr(router_module, "get_activity_by_id", lambda aid: {"activity_id": aid, "is_downloaded": False})
    monkeypatch.setattr(router_module, "ultimate_task_executioner", lambda **kw: ute_calls.append(kw))
    monkeypatch.setattr(router_module, "activity_post_processing", lambda **kw: post_calls.append(kw))

    router_module._run_postprocess_task(25425218149)

    assert ute_calls == [{"force_task_id": 19, "aid": 25425218149}]
    assert post_calls == [{"manual_list": [25425218149]}]







