"""Tests for dataset health scans (error-only requeue and watchdog helpers)."""

from __future__ import annotations

import datetime
from pathlib import Path

from irsol_data_pipeline.core.config import (
    CONVERTED_FITS_SUFFIX,
    CORRECTED_FITS_SUFFIX,
    ERROR_JSON_SUFFIX,
    METADATA_JSON_SUFFIX,
    SLIT_PREVIEW_ERROR_JSON_SUFFIX,
)
from irsol_data_pipeline.core.models import ObservationDay
from irsol_data_pipeline.pipeline.dataset_health import (
    find_error_only_measurements,
    find_unprocessed_measurements,
    is_stale_night,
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


class TestIsStaleNight:
    def test_stale_night_with_raw_but_no_reduced_warns(self, tmp_path: Path):
        day = _make_day(tmp_path, "260101")
        (day.raw_dir / "4227_m1").mkdir()
        assert is_stale_night(day, today=datetime.date(2026, 2, 1)) is True

    def test_stale_night_with_z3bd_raw_but_no_reduced_warns(self, tmp_path: Path):
        day = _make_day(tmp_path, "260101")
        (day.raw_dir / "4227_m1.z3bd").write_bytes(b"\x00")
        assert is_stale_night(day, today=datetime.date(2026, 2, 1)) is True

    def test_fresh_night_is_silent(self, tmp_path: Path):
        day = _make_day(tmp_path, "260129")
        (day.raw_dir / "4227_m1.z3bd").write_bytes(b"\x00")
        assert is_stale_night(day, today=datetime.date(2026, 2, 1)) is False

    def test_night_with_reduced_dat_is_silent(self, tmp_path: Path):
        day = _make_day(tmp_path, "260101")
        (day.raw_dir / "4227_m1.z3bd").write_bytes(b"\x00")
        (day.reduced_dir / "4227_m1.dat").write_bytes(b"\x00")
        assert is_stale_night(day, today=datetime.date(2026, 2, 1)) is False

    def test_night_without_raw_data_is_silent(self, tmp_path: Path):
        day = _make_day(tmp_path, "260101")
        assert is_stale_night(day, today=datetime.date(2026, 2, 1)) is False

    def test_undatable_day_name_is_silent(self, tmp_path: Path):
        day = _make_day(tmp_path, "test_260101")
        (day.raw_dir / "4227_m1.z3bd").write_bytes(b"\x00")
        assert is_stale_night(day, today=datetime.date(2026, 2, 1)) is False

    def test_custom_threshold_is_respected(self, tmp_path: Path):
        day = _make_day(tmp_path, "260101")
        (day.raw_dir / "4227_m1.z3bd").write_bytes(b"\x00")
        assert (
            is_stale_night(day, today=datetime.date(2026, 1, 3), stale_after_days=7)
            is False
        )
        assert (
            is_stale_night(day, today=datetime.date(2026, 1, 8), stale_after_days=7)
            is True
        )


class TestFindUnprocessedMeasurements:
    def test_processed_missing_warns(self, tmp_path: Path):
        day = _make_day(tmp_path)
        (day.reduced_dir / "6302_m1.dat").write_bytes(b"\x00")
        assert find_unprocessed_measurements(day) == ["6302_m1"]

    def test_name_ok_inputs_only(self, tmp_path: Path):
        day = _make_day(tmp_path)
        (day.reduced_dir / "6302_m1.dat").write_bytes(b"\x00")
        (day.reduced_dir / "ff6302_m1.dat").write_bytes(b"\x00")
        (day.reduced_dir / "cal6302_m1.dat").write_bytes(b"\x00")
        (day.reduced_dir / "dark6302_m1.dat").write_bytes(b"\x00")
        (day.reduced_dir / "6302_m1.sav").write_bytes(b"\x00")
        assert find_unprocessed_measurements(day) == ["6302_m1"]

    def test_stem_with_fits_output_is_silent(self, tmp_path: Path):
        day = _make_day(tmp_path)
        (day.reduced_dir / "6302_m1.dat").write_bytes(b"\x00")
        _touch(day, f"260101_120000_6302_m1{CORRECTED_FITS_SUFFIX}")
        assert find_unprocessed_measurements(day) == []

    def test_error_only_stem_is_silent(self, tmp_path: Path):
        # error-only stems are the requeue case (P2), not the missing-output case
        day = _make_day(tmp_path)
        (day.reduced_dir / "6302_m1.dat").write_bytes(b"\x00")
        _touch(day, f"6302_m1{ERROR_JSON_SUFFIX}")
        assert find_unprocessed_measurements(day) == []

    def test_beam_and_limb_stems_use_new_pattern(self, tmp_path: Path):
        day = _make_day(tmp_path)
        (day.reduced_dir / "n5140m1.dat").write_bytes(b"\x00")
        (day.reduced_dir / "w5140m1_d5.dat").write_bytes(b"\x00")
        (day.reduced_dir / "limbE10N.dat").write_bytes(b"\x00")
        assert find_unprocessed_measurements(day) == [
            "limbE10N",
            "n5140m1",
            "w5140m1_d5",
        ]
