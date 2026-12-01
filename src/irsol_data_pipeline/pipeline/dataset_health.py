"""Dataset health scans for maintenance flows.

Pure filesystem helpers that identify measurements needing operator
attention: stems stuck on error-only artifacts (the flat-field pipeline
skips them unless forced) and measurements without any processed output.
"""

from __future__ import annotations

import datetime
from pathlib import Path

from irsol_data_pipeline.core.config import (
    DEFAULT_STALE_NIGHT_DAYS,
    ERROR_JSON_SUFFIX,
    SLIT_PREVIEW_ERROR_JSON_SUFFIX,
)
from irsol_data_pipeline.core.models import ObservationDay
from irsol_data_pipeline.pipeline.filesystem import (
    discover_measurement_files,
    find_timestamp_prefixed_outputs,
    get_processed_stem,
    is_measurement_flat_field_processed,
    processed_output_path,
)


def _has_fits_artefact(processed_dir: Path, stem: str) -> bool:
    """Return ``True`` when any FITS artifact exists for ``stem``.

    Covers both the current timestamp-prefixed naming and the legacy
    unprefixed ``<stem>_ffcorr.fits`` / ``<stem>_noff.fits`` names.
    """
    source_name = f"{stem}.dat"
    for kind in ("corrected_fits", "converted_fits"):
        if find_timestamp_prefixed_outputs(processed_dir, source_name, kind=kind):
            return True
        if processed_output_path(processed_dir, source_name, kind=kind).exists():
            return True
    return False


def find_error_only_measurements(day: ObservationDay) -> list[str]:
    """Find measurement stems stuck on an error-only artifact.

    A stem is *error-only* when ``<stem>_error.json`` exists in the day's
    ``processed/`` directory but no ``*_ffcorr.fits`` / ``*_noff.fits`` was
    ever produced.  The flat-field pipeline skips these stems unless run
    with ``force=True``, so they stay stuck forever without maintenance.

    Slit-preview errors (``*_slit_preview_error.json``) belong to another
    pipeline and are ignored.

    Args:
        day: Observation day to scan.

    Returns:
        Sorted list of stuck measurement stems.
    """
    processed_dir = day.processed_dir
    if not processed_dir.is_dir():
        return []
    stems: list[str] = []
    for path in sorted(processed_dir.iterdir()):
        if not path.is_file() or not path.name.endswith(ERROR_JSON_SUFFIX):
            continue
        if path.name.endswith(SLIT_PREVIEW_ERROR_JSON_SUFFIX):
            continue
        stem = path.name[: -len(ERROR_JSON_SUFFIX)]
        if _has_fits_artefact(processed_dir, stem):
            continue
        stems.append(stem)
    return sorted(stems)


def _raw_has_measurement_data(raw_dir: Path) -> bool:
    """Return ``True`` when the raw tree holds measurement data.

    On Sirius the day ``raw/`` folder holds one ``.z3bd`` master per
    measurement (the ``rdata`` archive keeps them as per-measurement
    directories); either layout counts.
    """
    if not raw_dir.is_dir():
        return False
    return any(raw_dir.iterdir())


def _reduced_has_dat(reduced_dir: Path) -> bool:
    """Return ``True`` when any ``.dat`` file exists in the reduced tree."""
    if not reduced_dir.is_dir():
        return False
    return any(reduced_dir.glob("*.dat"))


def is_stale_night(
    day: ObservationDay,
    *,
    today: datetime.date,
    stale_after_days: int = DEFAULT_STALE_NIGHT_DAYS,
) -> bool:
    """Return ``True`` for a night that was never reduced.

    A night is *stale* when its raw tree holds measurement data but no
    ``reduced/*.dat`` exists, and the night is at least ``stale_after_days``
    old.  Day folders that do not parse as ``YYMMDD`` (e.g. ``test_*``) are
    never reported, mirroring the slit-images minimum-age predicate.
    """
    day_date = day.date
    if day_date is None:
        return False
    cutoff = today - datetime.timedelta(days=stale_after_days)
    if day_date > cutoff:
        return False
    return _raw_has_measurement_data(day.raw_dir) and not _reduced_has_dat(
        day.reduced_dir,
    )


def find_unprocessed_measurements(day: ObservationDay) -> list[str]:
    """Find name-ok inputs whose processed output never appeared.

    Considers exactly the measurement files the flat-field pipeline would
    pick up (:func:`~irsol_data_pipeline.pipeline.filesystem.discover_measurement_files`,
    i.e. the widened observation pattern) and reports those without any
    flat-field artifact (``*_ffcorr.fits`` / ``*_noff.fits`` /
    ``*_error.json``).  Stems carrying only ``*_error.json`` are the
    requeue case handled by :func:`find_error_only_measurements`.
    """
    stems: list[str] = []
    for path in discover_measurement_files(day.reduced_dir):
        if is_measurement_flat_field_processed(day.processed_dir, path.name):
            continue
        stems.append(get_processed_stem(path.name))
    return stems
