"""Unit tests for the maintenance-fits-status flow."""

from __future__ import annotations

import importlib
from pathlib import Path

import pytest

from irsol_data_pipeline.core.config import (
    CORRECTED_FITS_SUFFIX,
    ERROR_JSON_SUFFIX,
    METADATA_JSON_SUFFIX,
    PROCESSED_DIRNAME,
    RAW_DIRNAME,
    REDUCED_DIRNAME,
)
from irsol_data_pipeline.core.models import DayProcessingResult
from irsol_data_pipeline.prefect.flows.maintenance import fits_status as mod


@pytest.fixture(autouse=True)
def _noop_mode(monkeypatch: pytest.MonkeyPatch):
    """Run these tests with the no-op decorators regardless of test order.

    ``test_flows_command`` reloads this module with ``PREFECT_ENABLED=1``
    to build real deployments; a real flow object would then try to reach
    a Prefect API here.
    """
    monkeypatch.delenv("PREFECT_ENABLED", raising=False)
    importlib.reload(mod)
    yield


def _make_day(root: Path, name: str, artifacts: list[str]) -> Path:
    day_path = root / "2026" / name
    (day_path / RAW_DIRNAME).mkdir(parents=True, exist_ok=True)
    (day_path / REDUCED_DIRNAME).mkdir(parents=True, exist_ok=True)
    processed_dir = day_path / PROCESSED_DIRNAME
    processed_dir.mkdir(parents=True, exist_ok=True)
    for artifact in artifacts:
        (processed_dir / artifact).write_text("{}", encoding="utf-8")
    return day_path


class TestRequeueErrorOnlyDays:
    def test_requeues_only_error_only_days_with_force(
        self,
        tmp_path: Path,
        monkeypatch,
    ):
        _make_day(tmp_path, "260101", [f"err_stem{ERROR_JSON_SUFFIX}"])
        _make_day(
            tmp_path,
            "260102",
            [
                f"fits_stem{ERROR_JSON_SUFFIX}",
                f"260102_120000_fits_stem{CORRECTED_FITS_SUFFIX}",
            ],
        )
        _make_day(tmp_path, "260103", [f"meta_stem{METADATA_JSON_SUFFIX}"])
        calls: list[dict] = []

        def _fake_requeue(**kwargs):
            calls.append(kwargs)
            return DayProcessingResult(day_name=kwargs["day_path"].name)

        monkeypatch.setattr(
            mod,
            "process_daily_unprocessed_measurements",
            _fake_requeue,
        )
        result = mod.maintenance_fits_status(roots=(str(tmp_path),), log_file=None)

        assert [call["day_path"].name for call in calls] == ["260101"]
        assert calls[0]["force_override"] is True
        assert calls[0]["convert_on_ff_failure"] is True
        assert result == ["err_stem"]
