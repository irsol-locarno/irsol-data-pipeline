"""Dataset health scans for maintenance flows.

Pure filesystem helpers that identify measurements needing operator
attention: stems stuck on error-only artifacts (the flat-field pipeline
skips them unless forced) and measurements without any processed output.
"""

from __future__ import annotations

from pathlib import Path

from irsol_data_pipeline.core.config import (
    CORRECTED_FITS_SUFFIX,
    CONVERTED_FITS_SUFFIX,
    ERROR_JSON_SUFFIX,
    SLIT_PREVIEW_ERROR_JSON_SUFFIX,
)
from irsol_data_pipeline.core.models import ObservationDay
from irsol_data_pipeline.pipeline.filesystem import (
    find_timestamp_prefixed_outputs,
    processed_output_path,
)

_FITS_SUFFIXES = (CORRECTED_FITS_SUFFIX, CONVERTED_FITS_SUFFIX)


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
