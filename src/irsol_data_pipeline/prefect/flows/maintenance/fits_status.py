"""Maintenance flow for flat-field fits status.

Two responsibilities, one scan pass over the dataset roots:

1. Requeue measurements stuck on error-only artifacts (``<stem>_error.json``
   but no FITS output).  The flat-field pipeline skips such stems unless
   forced, so they need a ``force=True`` re-run of ``ff-correction-daily``.
2. Watchdog warnings (flow log warnings, visible in the Prefect UI) for
   stale nights -- raw measurements but no ``reduced/*.dat`` after
   ``stale_after_days`` -- and for name-ok measurements whose processed
   output never appeared.

Naming convention: maintenance/<scope>
  Flow:  maintenance-fits-status
  Tasks: maintenance-fits-status/<verb>-<noun>/<context>
"""

from __future__ import annotations

import datetime
from pathlib import Path

from loguru import logger

from irsol_data_pipeline.core.config import DEFAULT_STALE_NIGHT_DAYS
from irsol_data_pipeline.core.models import DayProcessingResult, ObservationDay
from irsol_data_pipeline.pipeline.dataset_health import (
    find_error_only_measurements,
    find_unprocessed_measurements,
    is_stale_night,
)
from irsol_data_pipeline.pipeline.filesystem import (
    discover_observation_days,
)
from irsol_data_pipeline.prefect.decorators import flow, task
from irsol_data_pipeline.prefect.flows.flat_field_correction import (
    process_daily_unprocessed_measurements,
)
from irsol_data_pipeline.prefect.patch_logging import PrefectLogLevel, setup_logging
from irsol_data_pipeline.prefect.variables import resolve_dataset_roots


@task(task_run_name="maintenance-fits-status/discover-days/{root.name}")
def scan_observation_days_task(root: Path) -> list[ObservationDay]:
    """Task: discover all observation days under the dataset root.
    Args:
        root: Dataset root.
    Returns:
        Sorted list of :class:`~irsol_data_pipeline.core.models.ObservationDay`
        objects.
    """
    days = discover_observation_days(root)
    logger.info(
        "Discovered observation days for fits-status maintenance",
        root=root,
        count=len(days),
    )
    return days


@task(task_run_name="maintenance-fits-status/requeue-day/{day_path.name}")
def requeue_day_task(
    day_path: Path,
    log_level: PrefectLogLevel,
) -> DayProcessingResult:
    """Task: re-run the flat-field flow for one day with ``force=True``.
    ``convert_on_ff_failure=True`` so a re-run that still fails at least
    publishes a ``*_noff.fits`` instead of another bare error json.
    """
    return process_daily_unprocessed_measurements(
        day_path=day_path,
        log_level=log_level,
        convert_on_ff_failure=True,
        force_override=True,
    )


@flow(
    name="maintenance-fits-status",
    flow_run_name="maintenance/fits-status",
    description=(
        "Requeue measurements stuck on error-only flat-field artifacts and "
        "warn about stale or unprocessed observations"
    ),
)
def maintenance_fits_status(
    roots: tuple[str, ...] = tuple(),
    stale_after_days: int = DEFAULT_STALE_NIGHT_DAYS,
    log_level: PrefectLogLevel = PrefectLogLevel.INFO,
    log_file: str | None = "maintenance-fits-status.log",
) -> list[str]:
    """Scan the dataset roots, requeue error-only measurements and warn.

    Args:
        roots: Dataset root path(s). If not set, the default path(s) from the
            Prefect Variable ``data-root-path`` are used.
        stale_after_days: Age threshold for the stale-night watchdog.
        log_level: Logging level for the Prefect flow.
        log_file: Path to the rotating log file. Defaults to
            ``maintenance-fits-status.log``.  Pass ``None`` to disable file
            logging.
    Returns:
        Requeued measurement stems.
    """
    setup_logging(level=log_level, log_file=log_file)
    root_paths = resolve_dataset_roots(roots)
    logger.info(
        "Starting fits-status maintenance",
        roots=[str(p) for p in root_paths],
        root_count=len(root_paths),
        stale_after_days=stale_after_days,
    )
    today = datetime.date.today()
    requeued: list[str] = []
    for root_path in root_paths:
        for day in scan_observation_days_task(root_path):
            error_only = find_error_only_measurements(day)
            if error_only:
                logger.warning(
                    "Requeueing measurements stuck on error-only artifacts",
                    day=day.name,
                    stems=error_only,
                )
                requeue_day_task(day.path, log_level)
                requeued.extend(error_only)
            if is_stale_night(
                day,
                today=today,
                stale_after_days=stale_after_days,
            ):
                logger.warning(
                    "Stale night {}: raw measurements present but no "
                    "reduced/*.dat -- reduction never ran ({} days)",
                    day.name,
                    stale_after_days,
                )
            for stem in find_unprocessed_measurements(day):
                logger.warning(
                    "Measurement {}/{} has no processed output",
                    day.name,
                    stem,
                )
    logger.success("Fits-status maintenance complete", requeued=len(requeued))
    return requeued
