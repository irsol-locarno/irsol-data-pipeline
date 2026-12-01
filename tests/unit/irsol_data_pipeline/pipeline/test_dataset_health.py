"""Tests for dataset health scans (error-only requeue and watchdog helpers)."""

from __future__ import annotations

from pathlib import Path

from irsol_data_pipeline.core.config import (
    CORRECTED_FITS_SUFFIX,
    CONVERTED_FITS_SUFFIX,
    ERROR_JSON_SUFFIX,
    METADATA_JSON_SUFFIX,
    SLIT_PREVIEW_ERROR_JSON_SUFFIX,
)
from irsol_data_pipeline.core.models import ObservationDay
from irsol_data_pipeline.pipeline.dataset_health import (
    find_error_only_measurements,
)
from irsol_data_pipeline.pipeline.filesystem import (
    processed_dir_for_day,
    raw_dir_for_day,
    reduced_dir_for_day,
)


def _make_day(root: Path, name: str = "260101") -> ObservationDay:
    day_path = root / "2026" / name
    raw_dir = raw_dir_for_day(day_path)
    reduced_dir = reduced_dir_for_day(day_path)
    processed_dir = processed_dir_for_day(day_path)
    for directory in (raw_dir, reduced_dir, processed_dir):
        directory.mkdir(parents=True, exist_ok=True)
    return ObservationDay(
        path=day_path,
        raw_dir=raw_dir,
        reduced_dir=reduced_dir,
        processed_dir=processed_dir,
    )


def _touch(day: ObservationDay, name: str) -> None:
    (day.processed_dir / name).write_text("{}", encoding="utf-8")


class TestFindErrorOnlyMeasurements:
    def test_error_only_stem_is_found(self, tmp_path: Path):
        day = _make_day(tmp_path)
        _touch(day, f"err_stem{ERROR_JSON_SUFFIX}")
        assert find_error_only_measurements(day) == ["err_stem"]

    def test_stem_with_corrected_fits_is_not_found(self, tmp_path: Path):
        day = _make_day(tmp_path)
        _touch(day, f"fits_stem{ERROR_JSON_SUFFIX}")
        _touch(day, f"260101_120000_fits_stem{CORRECTED_FITS_SUFFIX}")
        assert find_error_only_measurements(day) == []

    def test_stem_with_converted_fits_is_not_found(self, tmp_path: Path):
        day = _make_day(tmp_path)
        _touch(day, f"fits_stem{ERROR_JSON_SUFFIX}")
        _touch(day, f"260101_120000_fits_stem{CONVERTED_FITS_SUFFIX}")
        assert find_error_only_measurements(day) == []

    def test_stem_with_legacy_unprefixed_fits_is_not_found(self, tmp_path: Path):
        day = _make_day(tmp_path)
        _touch(day, f"legacy_stem{ERROR_JSON_SUFFIX}")
        _touch(day, f"legacy_stem{CORRECTED_FITS_SUFFIX}")
        assert find_error_only_measurements(day) == []

    def test_metadata_only_stem_is_not_found(self, tmp_path: Path):
        day = _make_day(tmp_path)
        _touch(day, f"meta_stem{METADATA_JSON_SUFFIX}")
        assert find_error_only_measurements(day) == []

    def test_slit_preview_error_is_not_found(self, tmp_path: Path):
        day = _make_day(tmp_path)
        _touch(day, f"sp_stem{SLIT_PREVIEW_ERROR_JSON_SUFFIX}")
        assert find_error_only_measurements(day) == []

    def test_missing_processed_dir_returns_empty(self, tmp_path: Path):
        day_path = tmp_path / "2026" / "260101"
        day = ObservationDay(
            path=day_path,
            raw_dir=raw_dir_for_day(day_path),
            reduced_dir=reduced_dir_for_day(day_path),
            processed_dir=processed_dir_for_day(day_path),
        )
        assert find_error_only_measurements(day) == []

    def test_multiple_stems_sorted(self, tmp_path: Path):
        day = _make_day(tmp_path)
        _touch(day, f"b_stem{ERROR_JSON_SUFFIX}")
        _touch(day, f"a_stem{ERROR_JSON_SUFFIX}")
        _touch(day, f"fits_stem{ERROR_JSON_SUFFIX}")
        _touch(day, f"260101_120000_fits_stem{CORRECTED_FITS_SUFFIX}")
        assert find_error_only_measurements(day) == ["a_stem", "b_stem"]
