"""Filesystem discovery utilities.

Functions for scanning the dataset hierarchy and discovering observation
folders, measurement files, and flat-field files.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Literal

from loguru import logger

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
    SLIT_PREVIEW_ERROR_JSON_SUFFIX,
    SLIT_PREVIEW_PNG_SUFFIX,
)
from irsol_data_pipeline.core.models import ObservationDay
from irsol_data_pipeline.prefect.decorators import task

# Pattern: <wavelength>_m<id>.dat  (e.g. 6302_m1.dat)
# Widened (2026-12-01, Sirius reduced/ evidence) to also match:
#   * beam-split stems with an optional compass prefix (n/s/w/nw/sw) before
#     the wavelength, with either classic ``_m<id>`` (n4607_m1.dat,
#     n4536_m1.dat) or fused ``m<id>`` (n5140m1.dat) separation, plus an
#     optional ``_d<digit>`` offset suffix (w5140m1_d5.dat);
#   * limb-scan stems without wavelength/id (limbE10N.dat, limbW00.dat,
#     limbE30Sm2.dat).
# Capture groups stay (wavelength, measurement id) for the beam/classic
# family and are None for limb stems; no caller consumes them (match() is
# only used for truthiness).
OBSERVATION_PATTERN = re.compile(
    r"^(?:(?:nw|sw|n|s|w)?(\d+)(?:_m|m)(\d+)(?:_d\d+)?"
    r"|limb[EW]\d{2}[NS]?(?:m\d+)?)\.dat$"
)

# Pattern: ff<wavelength>_m<id>.dat  (e.g. ff6302_m1.dat)
# Widened (2026-12-01) for beam-split flats ff<prefix><wavelength>_m<id>.dat
# (e.g. ffn4536_m1.dat).  Fused ``m<id>`` flats (ffn5140m1.dat) are not an
# observed Sirius stem and stay unmatched.
FLATFIELD_PATTERN = re.compile(r"^ff(?:(?:nw|sw|n|s|w))?(\d+)_m(\d+)\.dat$")

# Patterns to ignore: cal*, dark*
IGNORED_PREFIXES = ("cal", "dark")


ProcessedOutputKind = Literal[
    "corrected_fits",
    "converted_fits",
    "error_json",
    "metadata_json",
    "flatfield_correction_data",
    "profile_corrected_png",
    "profile_original_png",
    "profile_converted_png",
    "slit_preview_png",
    "slit_preview_error_json",
]

ObservationDayPredicate = Callable[[ObservationDay], bool]

# Output kinds whose filename gets a timestamp prefix.
TIMESTAMP_PREFIXED_KINDS: tuple[ProcessedOutputKind, ...] = (
    "corrected_fits",
    "converted_fits",
)

# A pair: the glob must match whatever the format produces or
# the find-on-disk checks stop matching and everything reprocesses forever.
# contrast reads this convention in sirius_extraction/raw_extractor.py -> update it alongside!
_TIMESTAMP_PREFIX_FORMAT = "%y%m%d_%H%M%S"
_TIMESTAMP_GLOB_PREFIX = "??????_??????_"

PROCESSED_SUFFIX_BY_KIND: dict[ProcessedOutputKind, str] = {
    "corrected_fits": CORRECTED_FITS_SUFFIX,
    "converted_fits": CONVERTED_FITS_SUFFIX,
    "error_json": ERROR_JSON_SUFFIX,
    "metadata_json": METADATA_JSON_SUFFIX,
    "flatfield_correction_data": FLATFIELD_CORRECTION_DATA_SUFFIX,
    "profile_corrected_png": PROFILE_CORRECTED_PNG_SUFFIX,
    "profile_original_png": PROFILE_ORIGINAL_PNG_SUFFIX,
    "profile_converted_png": PROFILE_CONVERTED_PNG_SUFFIX,
    "slit_preview_png": SLIT_PREVIEW_PNG_SUFFIX,
    "slit_preview_error_json": SLIT_PREVIEW_ERROR_JSON_SUFFIX,
}


def raw_dir_for_day(day_path: Path) -> Path:
    """Return the canonical raw directory for an observation day path."""
    return day_path / RAW_DIRNAME


def reduced_dir_for_day(day_path: Path) -> Path:
    """Return the canonical reduced directory for an observation day path."""
    return day_path / REDUCED_DIRNAME


def processed_dir_for_day(day_path: Path) -> Path:
    """Return the canonical processed directory for an observation day path."""
    return day_path / PROCESSED_DIRNAME


def processed_cache_dir_for_day(day_path: Path) -> Path:
    """Return the canonical processed cache directory for an observation day
    path."""
    return processed_dir_for_day(day_path) / CACHE_DIRNAME


def processed_dir_for_measurement(measurement_path: Path) -> Path:
    """Return the default processed directory for a measurement path."""
    return measurement_path.parent.parent / PROCESSED_DIRNAME


def processed_output_path(
    processed_dir: Path,
    source_name: str,
    kind: ProcessedOutputKind,
    timestamp: datetime | None = None,
) -> Path:
    """Build a canonical processed output path for a source measurement name.

    A *timestamp* is rendered as a filename prefix for the timestamp-
    prefixed kinds, and ignored for all others.
    """
    stem = get_processed_stem(source_name)
    if timestamp is not None and kind in TIMESTAMP_PREFIXED_KINDS:
        stem = f"{timestamp.strftime(_TIMESTAMP_PREFIX_FORMAT)}_{stem}"
    return processed_dir / f"{stem}{PROCESSED_SUFFIX_BY_KIND[kind]}"


def flatfield_correction_cache_path(flatfield_path: Path) -> Path:
    """Return the flat-field correction cache path for a flat-field .dat
    path."""
    cache_filename = f"{flatfield_path.stem}_correction_cache.fits"
    day_path = flatfield_path.parent.parent
    return processed_cache_dir_for_day(day_path) / "flat-field-cache" / cache_filename


def sdo_cache_dir_path(day_path: Path) -> Path:
    """Return the SDO FITS cache directory for an observation day path."""
    return processed_cache_dir_for_day(day_path) / "sdo"


def delete_empty_dirs(path: Path):
    """Recursively deletes empty directories, including the one pointed to by
    the input argument, if empty."""
    if not path.is_dir():
        return
    for child in path.iterdir():
        if child.is_dir():
            delete_empty_dirs(child)
    # After deleting empty subdirs, check if current dir is empty
    if not any(path.iterdir()):
        logger.debug("Deleting empty directory", path=path)
        path.rmdir()


@task(task_run_name="dataset/discover-days/{root.name}")
def discover_observation_days(
    root: Path,
    predicate: ObservationDayPredicate | None = None,
) -> list[ObservationDay]:
    """Scan the dataset root and discover all observation day folders.

    Expects a hierarchy of ``<root>/<year>/<day>/`` where each day
    has a ``reduced/`` subfolder.

    Args:
        root: The dataset root directory.
        predicate: Optional filter returning ``True`` for days that should be
            included.

    Returns:
        Sorted list of ObservationDay objects.
    """
    with logger.contextualize(root=root):
        logger.info("Scanning observation days")
        days: list[ObservationDay] = []

        if not root.is_dir():
            logger.debug("Observation root does not exist")
            return days

        try:
            year_dirs = sorted(root.iterdir())
        except PermissionError:
            logger.warning("Permission denied listing root directory, skipping")
            return days

        for year_dir in year_dirs:
            with logger.contextualize(year=year_dir):
                try:
                    year_is_dir = year_dir.is_dir()
                except PermissionError:
                    logger.warning(
                        "Permission denied checking year directory, skipping",
                    )
                    continue
                if not year_is_dir:
                    logger.warning("Skipping non-directory in root")
                    continue
                logger.info("Scanning year")
                try:
                    day_dirs = sorted(year_dir.iterdir())
                except PermissionError:
                    logger.warning(
                        "Permission denied listing year directory, skipping",
                    )
                    continue
                for day_dir in day_dirs:
                    with logger.contextualize(day=day_dir.name):
                        try:
                            day_is_dir = day_dir.is_dir()
                        except PermissionError:
                            logger.warning(
                                "Permission denied checking day directory, skipping",
                            )
                            continue
                        if not day_is_dir:
                            logger.warning("Skipping non-directory")
                            continue
                        reduced = day_dir / REDUCED_DIRNAME
                        try:
                            reduced_is_dir = reduced.is_dir()
                        except PermissionError:
                            logger.warning(
                                "Permission denied checking reduced directory, skipping",
                            )
                            continue
                        if not reduced_is_dir:
                            logger.warning(
                                "Skipping day without reduced directory",
                            )
                            continue
                        days.append(
                            ObservationDay(
                                path=day_dir,
                                raw_dir=day_dir / RAW_DIRNAME,
                                reduced_dir=reduced,
                                processed_dir=day_dir / PROCESSED_DIRNAME,
                            ),
                        )

        if predicate is not None:
            days = [day for day in days if predicate(day)]

        days_sorted = sorted(days, key=lambda d: d.path)
        logger.info("Discovered observation days", count=len(days_sorted))
        return days_sorted


def discover_measurement_files(reduced_dir: Path) -> list[Path]:
    """Find all observation .dat files in a reduced directory.

    Excludes flat-field, calibration, and dark files.

    Args:
        reduced_dir: Path to the reduced/ folder of an observation day.

    Returns:
        Sorted list of measurement file paths.
    """
    with logger.contextualize(reduced_dir=reduced_dir):
        logger.debug("Scanning measurement files")
        if not reduced_dir.is_dir():
            logger.debug("Reduced directory does not exist")
            return []

        files: list[Path] = []
        try:
            entries = sorted(reduced_dir.iterdir())
        except PermissionError:
            logger.warning(
                "Permission denied listing reduced directory, skipping",
            )
            return []
        for p in entries:
            if not p.is_file() or not p.name.endswith(".dat"):
                continue
            # Skip flat-field files
            if FLATFIELD_PATTERN.match(p.name):
                continue
            # Skip calibration and dark files
            if any(p.name.lower().startswith(prefix) for prefix in IGNORED_PREFIXES):
                continue
            # Must match observation pattern
            if OBSERVATION_PATTERN.match(p.name):
                files.append(p)

        files_sorted = sorted(files)
        logger.debug(
            "Discovered measurement files",
            count=len(files_sorted),
        )
        return files_sorted


def discover_flatfield_files(reduced_dir: Path) -> list[Path]:
    """Find all flat-field .dat files in a reduced directory.

    Args:
        reduced_dir: Path to the reduced/ folder.

    Returns:
        Sorted list of flat-field file paths.
    """
    with logger.contextualize(reduced_dir=reduced_dir):
        logger.debug("Scanning flat-field files")
        if not reduced_dir.is_dir():
            logger.debug("Reduced directory does not exist")
            return []

        files: list[Path] = []
        try:
            entries = sorted(reduced_dir.iterdir())
        except PermissionError:
            logger.warning(
                "Permission denied listing reduced directory, skipping",
            )
            return []
        for p in entries:
            if p.is_file() and FLATFIELD_PATTERN.match(p.name):
                files.append(p)

        files_sorted = sorted(files)
        logger.debug(
            "Discovered flat-field files",
            count=len(files_sorted),
        )
        return files_sorted


def get_processed_stem(source_name: str) -> str:
    """Derive a processed file stem from a source file name.

    Example: ``6302_m1.dat`` -> ``6302_m1``

    Args:
        source_name: The source .dat filename.

    Returns:
        Base stem for processed output files.
    """
    return Path(source_name).stem


def find_timestamp_prefixed_outputs(
    processed_dir: Path,
    source_name: str,
    kind: ProcessedOutputKind,
) -> list[Path]:
    """Find outputs for a measurement whose timestamp prefix is unknown without
    reading its metadata, so matched by glob rather than exact path."""
    stem = get_processed_stem(source_name)
    suffix = PROCESSED_SUFFIX_BY_KIND[kind]
    pattern = f"{_TIMESTAMP_GLOB_PREFIX}{stem}{suffix}"
    return list(processed_dir.glob(pattern))


def is_measurement_flat_field_processed(processed_dir: Path, source_name: str) -> bool:
    """Check whether a ``*_corrected.fits``, ``*_converted.fits`` or
    ``*_error.json`` artifact already exists for a measurement."""
    with logger.contextualize(processed_dir=processed_dir, source_name=source_name):
        has_corrected_fits = bool(
            find_timestamp_prefixed_outputs(
                processed_dir,
                source_name,
                kind="corrected_fits",
            ),
        )
        has_converted_fits = bool(
            find_timestamp_prefixed_outputs(
                processed_dir,
                source_name,
                kind="converted_fits",
            ),
        )
        error = processed_output_path(
            processed_dir,
            source_name,
            kind="error_json",
        )
        is_processed = has_corrected_fits or has_converted_fits or error.exists()
        logger.debug(
            "Checked processed state",
            has_corrected_fits=has_corrected_fits,
            has_converted_fits=has_converted_fits,
            has_error_json=error.exists(),
            is_processed=is_processed,
        )
        return is_processed


def is_measurement_slit_preview_generated(
    processed_dir: Path,
    source_name: str,
) -> bool:
    """Check whether a slit preview has already been generated.

    A slit preview is considered generated if either a
    ``*_slit_preview.png`` or ``*_slit_preview_error.json`` file exists.

    Args:
        processed_dir: Path to the processed/ folder.
        source_name: Source .dat filename.

    Returns:
        True if slit preview already exists.
    """
    preview = processed_output_path(processed_dir, source_name, kind="slit_preview_png")
    error = processed_output_path(
        processed_dir,
        source_name,
        kind="slit_preview_error_json",
    )
    return preview.exists() or error.exists()
