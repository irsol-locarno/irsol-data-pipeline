"""Tests for filesystem discovery utilities."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from unittest.mock import patch

import pytest

from irsol_data_pipeline.core.config import (
    CACHE_DIRNAME,
    CONVERTED_FITS_SUFFIX,
    CORRECTED_FITS_SUFFIX,
    ERROR_JSON_SUFFIX,
    FLATFIELD_CORRECTION_DATA_SUFFIX,
    METADATA_JSON_SUFFIX,
    PROCESSED_DIRNAME,
    PROFILE_CONVERTED_PNG_SUFFIX,
    PROFILE_CORRECTED_PNG_SUFFIX,
    PROFILE_ORIGINAL_PNG_SUFFIX,
    RAW_DIRNAME,
    REDUCED_DIRNAME,
)
from irsol_data_pipeline.pipeline.filesystem import (
    _TIMESTAMP_GLOB_PREFIX,
    _TIMESTAMP_PREFIX_FORMAT,
    FLATFIELD_PATTERN,
    OBSERVATION_PATTERN,
    delete_empty_dirs,
    discover_flatfield_files,
    discover_measurement_files,
    discover_observation_days,
    flatfield_correction_cache_path,
    get_processed_stem,
    is_measurement_flat_field_processed,
    processed_cache_dir_for_day,
    processed_dir_for_day,
    processed_dir_for_measurement,
    processed_output_path,
    raw_dir_for_day,
    reduced_dir_for_day,
)


class TestPatterns:
    # Stems observed on Sirius reduced/ dirs (2026 nights 260416, 260107,
    # 260126, 260312, 260317, 260402, 260409) and older classic naming.
    @pytest.mark.parametrize(
        "name",
        [
            # classic <wavelength>_m<id>.dat
            "6302_m1.dat",
            "4078_m12.dat",
            "5886_m1.dat",
            "5140_m1.dat",
            "4607_m1.dat",
            # beam-split with underscore: <prefix><wavelength>_m<id>.dat
            "n4607_m1.dat",
            "n4607_m5.dat",
            "n4536_m1.dat",
            # beam-split without underscore: <prefix><wavelength>m<id>.dat
            "n5140m1.dat",
            "n5140m1_d5.dat",
            "w5140m1.dat",
            "w5140m1_d5.dat",
            "s5140m1.dat",
            "sw5140m1_d5.dat",
            "nw5140m1.dat",
            # limb scans: limb<E|W><pos>[N|m<id>]...
            "limbE00.dat",
            "limbE00m2.dat",
            "limbE10N.dat",
            "limbE30Sm2.dat",
            "limbW00.dat",
            "limbW10Nm2.dat",
            "limbW60S.dat",
        ],
    )
    def test_observation_pattern_matches(self, name: str):
        assert OBSERVATION_PATTERN.match(name)

    @pytest.mark.parametrize(
        "name",
        [
            # flat-fields are not observations
            "ff6302_m1.dat",
            "ffn4536_m1.dat",
            "ffn5140m1.dat",
            # ignored prefixes must never match, even without the
            # discover_measurement_files IGNORED_PREFIXES filter
            "cal6302_m1.dat",
            "dark6302_m1.dat",
            "cal4607_m1.dat",
            "dark00080_m1.dat",
            # non-.dat / garbage
            "6302_m1.sav",
            "6302_m1.dat.bak",
            "garbage.dat",
            "m1.dat",
            "n6302.dat",
            "n5140m1_d.dat",
            "limb.dat",
            "limbE.dat",
            "limbX00.dat",
            "limbE00Z.dat",
            "",
        ],
    )
    def test_observation_pattern_rejects(self, name: str):
        assert not OBSERVATION_PATTERN.match(name)

    @pytest.mark.parametrize(
        "name",
        [
            "ff6302_m1.dat",
            "ff4078_m3.dat",
            # beam-split flat: ff<prefix><wavelength>_m<id>.dat
            "ffn4536_m1.dat",
            "ffn4536_m5.dat",
            "ffn4607_m1.dat",
        ],
    )
    def test_flatfield_pattern_matches(self, name: str):
        assert FLATFIELD_PATTERN.match(name)

    @pytest.mark.parametrize(
        "name",
        [
            "6302_m1.dat",
            "cal6302_m1.dat",
            "dark6302_m1.dat",
            "ff6302_m1.sav",
            "ff.dat",
            "garbage.dat",
            # no-underscore beam flat naming is not an observed Sirius stem
            "ffn5140m1.dat",
        ],
    )
    def test_flatfield_pattern_rejects(self, name: str):
        assert not FLATFIELD_PATTERN.match(name)


class TestDiscoverObservationDays:
    def test_discovers_days(self, tmp_path: Path):
        # Create: root/2024/240713/reduced/
        day_dir = tmp_path / "2024" / "240713"
        (day_dir / REDUCED_DIRNAME).mkdir(parents=True)
        (day_dir / RAW_DIRNAME).mkdir(parents=True)

        days = discover_observation_days(tmp_path)
        assert len(days) == 1
        assert days[0].name == "240713"
        assert days[0].raw_dir == day_dir / RAW_DIRNAME
        assert days[0].reduced_dir == day_dir / REDUCED_DIRNAME
        assert days[0].processed_dir == day_dir / PROCESSED_DIRNAME

    def test_skips_dirs_without_reduced(self, tmp_path: Path):
        day_dir = tmp_path / "2024" / "240713"
        day_dir.mkdir(parents=True)

        days = discover_observation_days(tmp_path)
        assert len(days) == 0

    def test_multiple_years(self, tmp_path: Path):
        for year, day in [("2024", "240713"), ("2025", "251111")]:
            d = tmp_path / year / day
            (d / REDUCED_DIRNAME).mkdir(parents=True)

        days = discover_observation_days(tmp_path)
        assert len(days) == 2

    def test_nonexistent_root(self, tmp_path: Path):
        days = discover_observation_days(tmp_path / "nonexistent")
        assert len(days) == 0

    def test_applies_predicate_filter(self, tmp_path):
        for year, day in [("2024", "240713"), ("2025", "251111")]:
            d = tmp_path / year / day
            (d / REDUCED_DIRNAME).mkdir(parents=True)

        days = discover_observation_days(
            tmp_path,
            predicate=lambda day: day.name.startswith("24"),
        )
        assert [day.name for day in days] == ["240713"]

    def test_skips_inaccessible_root(self, tmp_path: Path):
        with patch.object(Path, "iterdir", side_effect=PermissionError("denied")):
            days = discover_observation_days(tmp_path)
        assert days == []

    def test_skips_inaccessible_year_dir(self, tmp_path: Path):
        year_dir = tmp_path / "2024"
        accessible_year_dir = tmp_path / "2025"
        day_dir = accessible_year_dir / "251111"
        (day_dir / REDUCED_DIRNAME).mkdir(parents=True)
        year_dir.mkdir()

        original_iterdir = Path.iterdir

        def selective_iterdir(self):
            if str(self) == str(year_dir):
                raise PermissionError("denied")
            return original_iterdir(self)

        with patch.object(Path, "iterdir", selective_iterdir):
            days = discover_observation_days(tmp_path)

        assert len(days) == 1
        assert days[0].name == "251111"


class TestDiscoverMeasurementFiles:
    def test_finds_measurements(self, tmp_path: Path):
        (tmp_path / "6302_m1.dat").touch()
        (tmp_path / "6302_m2.dat").touch()
        (tmp_path / "ff6302_m1.dat").touch()
        (tmp_path / "cal6302_m1.dat").touch()
        (tmp_path / "dark2000_m1.dat").touch()

        files = discover_measurement_files(tmp_path)
        names = [f.name for f in files]
        assert "6302_m1.dat" in names
        assert "6302_m2.dat" in names
        assert "ff6302_m1.dat" not in names
        assert "cal6302_m1.dat" not in names
        assert "dark2000_m1.dat" not in names

    def test_empty_dir(self, tmp_path: Path):
        files = discover_measurement_files(tmp_path)
        assert len(files) == 0

    def test_nonexistent_dir(self, tmp_path: Path):
        files = discover_measurement_files(tmp_path / "nonexistent")
        assert len(files) == 0

    def test_skips_inaccessible_dir(self, tmp_path: Path):
        (tmp_path / "6302_m1.dat").touch()
        with patch.object(Path, "iterdir", side_effect=PermissionError("denied")):
            files = discover_measurement_files(tmp_path)
        assert files == []


class TestDiscoverFlatfieldFiles:
    def test_finds_flatfields(self, tmp_path: Path):
        (tmp_path / "ff6302_m1.dat").touch()
        (tmp_path / "ff4078_m1.dat").touch()
        (tmp_path / "6302_m1.dat").touch()

        files = discover_flatfield_files(tmp_path)
        names = [f.name for f in files]
        assert "ff6302_m1.dat" in names
        assert "ff4078_m1.dat" in names
        assert "6302_m1.dat" not in names

    def test_skips_inaccessible_dir(self, tmp_path: Path):
        (tmp_path / "ff6302_m1.dat").touch()
        with patch.object(Path, "iterdir", side_effect=PermissionError("denied")):
            files = discover_flatfield_files(tmp_path)
        assert files == []


class TestGetProcessedStem:
    def test_basic(self):
        assert get_processed_stem("6302_m1.dat") == "6302_m1"

    def test_with_prefix(self):
        assert get_processed_stem("ff6302_m1.dat") == "ff6302_m1"


class TestDayDirectoryBuilders:
    def test_raw_dir_for_day(self, tmp_path: Path):
        day_path = tmp_path / "2025" / "251111"
        assert raw_dir_for_day(day_path) == day_path / RAW_DIRNAME

    def test_reduced_dir_for_day(self, tmp_path: Path):
        day_path = tmp_path / "2025" / "251111"
        assert reduced_dir_for_day(day_path) == day_path / REDUCED_DIRNAME

    def test_processed_dir_for_day(self, tmp_path: Path):
        day_path = tmp_path / "2025" / "251111"
        assert processed_dir_for_day(day_path) == day_path / PROCESSED_DIRNAME

    def test_processed_cache_dir_for_day(self, tmp_path: Path):
        day_path = tmp_path / "2025" / "251111"
        assert processed_cache_dir_for_day(day_path) == (
            day_path / PROCESSED_DIRNAME / CACHE_DIRNAME
        )


class TestMeasurementPathBuilders:
    def test_processed_dir_for_measurement(self, tmp_path: Path):
        measurement_path = (
            tmp_path / "2025" / "251111" / REDUCED_DIRNAME / "6302_m1.dat"
        )
        assert processed_dir_for_measurement(measurement_path) == (
            tmp_path / "2025" / "251111" / PROCESSED_DIRNAME
        )

    def test_flatfield_correction_cache_path(self, tmp_path: Path):
        flatfield_path = (
            tmp_path / "2025" / "251111" / REDUCED_DIRNAME / "ff6302_m3.dat"
        )
        assert flatfield_correction_cache_path(flatfield_path) == (
            tmp_path
            / "2025"
            / "251111"
            / PROCESSED_DIRNAME
            / CACHE_DIRNAME
            / "flat-field-cache"
            / "ff6302_m3_correction_cache.fits"
        )


class TestProcessedOutputPath:
    def test_corrected_fits_path(self, tmp_path: Path):
        path = processed_output_path(tmp_path, "6302_m1.dat", kind="corrected_fits")
        assert path == tmp_path / f"6302_m1{CORRECTED_FITS_SUFFIX}"

    def test_error_json_path(self, tmp_path: Path):
        path = processed_output_path(tmp_path, "6302_m1.dat", kind="error_json")
        assert path == tmp_path / f"6302_m1{ERROR_JSON_SUFFIX}"

    def test_metadata_json_path(self, tmp_path: Path):
        path = processed_output_path(tmp_path, "6302_m1.dat", kind="metadata_json")
        assert path == tmp_path / f"6302_m1{METADATA_JSON_SUFFIX}"

    def test_flatfield_correction_data_path(self, tmp_path: Path):
        path = processed_output_path(
            tmp_path,
            "6302_m1.dat",
            kind="flatfield_correction_data",
        )
        assert path == tmp_path / f"6302_m1{FLATFIELD_CORRECTION_DATA_SUFFIX}"

    def test_profile_corrected_png_path(self, tmp_path: Path):
        path = processed_output_path(
            tmp_path,
            "6302_m1.dat",
            kind="profile_corrected_png",
        )
        assert path == tmp_path / f"6302_m1{PROFILE_CORRECTED_PNG_SUFFIX}"

    def test_profile_original_png_path(self, tmp_path: Path):
        path = processed_output_path(
            tmp_path,
            "6302_m1.dat",
            kind="profile_original_png",
        )
        assert path == tmp_path / f"6302_m1{PROFILE_ORIGINAL_PNG_SUFFIX}"

    def test_converted_fits_path(self, tmp_path: Path):
        path = processed_output_path(tmp_path, "6302_m1.dat", kind="converted_fits")
        assert path == tmp_path / f"6302_m1{CONVERTED_FITS_SUFFIX}"

    def test_profile_converted_png_path(self, tmp_path: Path):
        path = processed_output_path(
            tmp_path,
            "6302_m1.dat",
            kind="profile_converted_png",
        )
        assert path == tmp_path / f"6302_m1{PROFILE_CONVERTED_PNG_SUFFIX}"

    def test_processed_output_uses_stem_of_source_name(self, tmp_path: Path):
        path = processed_output_path(tmp_path, "nested.name.dat", kind="corrected_fits")
        assert path == tmp_path / f"nested.name{CORRECTED_FITS_SUFFIX}"

    def test_corrected_fits_path_without_timestamp_unchanged(self, tmp_path: Path):
        path = processed_output_path(
            tmp_path,
            "6302_m1.dat",
            kind="corrected_fits",
            timestamp=None,
        )
        assert path == tmp_path / f"6302_m1{CORRECTED_FITS_SUFFIX}"

    def test_corrected_fits_path_with_timestamp_is_prefixed(self, tmp_path: Path):
        timestamp = datetime(2026, 9, 7, 14, 30, 22)
        path = processed_output_path(
            tmp_path,
            "6302_m1.dat",
            kind="corrected_fits",
            timestamp=timestamp,
        )
        assert path == tmp_path / f"260907_143022_6302_m1{CORRECTED_FITS_SUFFIX}"

    def test_converted_fits_path_with_timestamp_is_prefixed(self, tmp_path: Path):
        timestamp = datetime(2026, 9, 7, 14, 30, 22)
        path = processed_output_path(
            tmp_path,
            "6302_m1.dat",
            kind="converted_fits",
            timestamp=timestamp,
        )
        assert path == tmp_path / f"260907_143022_6302_m1{CONVERTED_FITS_SUFFIX}"

    def test_metadata_json_path_ignores_timestamp(self, tmp_path: Path):
        timestamp = datetime(2026, 9, 7, 14, 30, 22)
        path = processed_output_path(
            tmp_path,
            "6302_m1.dat",
            kind="metadata_json",
            timestamp=timestamp,
        )
        assert path == tmp_path / f"6302_m1{METADATA_JSON_SUFFIX}"


class TestIsMeasurementProcessed:
    def test_not_processed(self, tmp_path: Path):
        assert not is_measurement_flat_field_processed(tmp_path, "6302_m1.dat")

    def test_corrected_fits_exists(self, tmp_path: Path):
        timestamp = datetime(2026, 9, 7, 14, 30, 22)
        processed_output_path(
            tmp_path,
            "6302_m1.dat",
            kind="corrected_fits",
            timestamp=timestamp,
        ).touch()
        assert is_measurement_flat_field_processed(tmp_path, "6302_m1.dat")

    def test_converted_fits_exists(self, tmp_path: Path):
        timestamp = datetime(2026, 9, 7, 14, 30, 22)
        processed_output_path(
            tmp_path,
            "6302_m1.dat",
            kind="converted_fits",
            timestamp=timestamp,
        ).touch()
        assert is_measurement_flat_field_processed(tmp_path, "6302_m1.dat")

    def test_error_exists(self, tmp_path: Path):
        processed_output_path(tmp_path, "6302_m1.dat", kind="error_json").touch()
        assert is_measurement_flat_field_processed(tmp_path, "6302_m1.dat")

    def test_prefers_centralized_output_builder(self, tmp_path: Path):
        timestamp = datetime(2026, 9, 7, 14, 30, 22)
        corrected_path = processed_output_path(
            tmp_path,
            "4078_m12.dat",
            kind="corrected_fits",
            timestamp=timestamp,
        )
        corrected_path.touch()
        assert is_measurement_flat_field_processed(tmp_path, "4078_m12.dat")

    def test_unprefixed_legacy_corrected_fits_is_not_matched(self, tmp_path: Path):
        # Pre-existing files written before the timestamp prefix was
        # introduced do not match the glob and are treated as not processed.
        processed_output_path(tmp_path, "6302_m1.dat", kind="corrected_fits").touch()
        assert not is_measurement_flat_field_processed(tmp_path, "6302_m1.dat")


class TestTimestampPrefixFormatAndGlobStayInSync:
    def test_glob_matches_what_the_format_produces(self, tmp_path: Path):
        # Drift guard: the write-side strftime format and the read-side glob
        # are a pair. If one changes without the other, nothing matches and
        # every measurement reprocesses forever.
        timestamp = datetime(2026, 9, 7, 14, 30, 22)
        filename = f"{timestamp.strftime(_TIMESTAMP_PREFIX_FORMAT)}_6302_m1.fits"
        (tmp_path / filename).touch()

        assert list(tmp_path.glob(f"{_TIMESTAMP_GLOB_PREFIX}6302_m1.fits")) == [
            tmp_path / filename,
        ]


class TestDeleteEmptyDirs:
    def test_delete_single_empty_dir(self, tmp_path: Path):
        empty_dir = tmp_path / "sub-dir"
        empty_dir.mkdir()
        assert empty_dir.exists()
        delete_empty_dirs(empty_dir)
        assert not empty_dir.exists()

    def test_delete_empty_dir_does_not_delete_dir_containing_file(self, tmp_path: Path):
        non_empty_dir = tmp_path / "sub-dir"
        non_empty_dir.mkdir()
        (non_empty_dir / "file").touch()
        delete_empty_dirs(non_empty_dir)
        assert non_empty_dir.exists()

    def test_delete_empty_dirs_recursively(self, tmp_path: Path):
        parent_dir = tmp_path / "sub-dir"
        child_dir = parent_dir / "sub-sub-dir"
        parent_dir.mkdir()
        child_dir.mkdir()
        assert child_dir.exists()
        delete_empty_dirs(parent_dir)
        assert not child_dir.exists()
        assert not parent_dir.exists()

    def test_delete_empty_dirs_recursively_but_not_those_containing_files(
        self,
        tmp_path: Path,
    ):
        parent_dir = tmp_path / "sub-dir"
        empty_child_dir = parent_dir / "sub-sub-dir-empty"
        non_empty_child_dir = parent_dir / "sub-sub-dir-non-empty"
        parent_dir.mkdir()
        empty_child_dir.mkdir()
        non_empty_child_dir.mkdir()
        inner_file = non_empty_child_dir / "file"
        inner_file.touch()
        assert empty_child_dir.exists()
        assert non_empty_child_dir.exists()
        assert inner_file.exists()
        delete_empty_dirs(parent_dir)
        assert not empty_child_dir.exists()
        assert parent_dir.exists()
        assert non_empty_child_dir.exists()
        assert inner_file.exists()
