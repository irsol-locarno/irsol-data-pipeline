"""Flat-field correction application using the spectroflat library."""

from __future__ import annotations

import numpy as np
from loguru import logger
from spectroflat.smile import OffsetMap
from spectroflat.smile.interpolated_correction import SmileInterpolator

from irsol_data_pipeline.core.models import StokesParameters
from irsol_data_pipeline.exceptions import (
    InvalidMeasurementDataException,
    SmileCorrectionException,
)


def apply_correction(
    stokes: StokesParameters,
    dust_flat: np.ndarray,
    offset_map: OffsetMap,
) -> StokesParameters:
    """Apply flat-field and smile correction to Stokes parameters.

    1. Divides Stokes I by the dust flat map (intensity correction).
    2. Applies smile correction to all four Stokes parameters.

    Unmeasured Stokes channels are stored in ZIMPOL ``.dat`` files as tiny
    placeholder arrays (``BYTARR(2,2)`` written by ``z3rework.pro`` for
    channels missing from the Stokes vector). Such channels do not match the
    image geometry and are passed through uncorrected instead of being fed to
    the smile interpolator.

    Args:
        stokes: Original Stokes parameters.
        dust_flat: Dust flat correction map from analysis.
        offset_map: Offset map for smile correction from analysis.

    Returns:
        Corrected StokesParameters.

    Raises:
        InvalidMeasurementDataException: If the Stokes I geometry does not
            match the flat-field geometry.
    """
    logger.debug(
        "Applying flat-field and smile correction",
        stokes_shape=stokes.i.shape,
        dust_flat_shape=dust_flat.shape,
    )

    # Handle extra dimension in dust_flat
    if dust_flat.ndim == 3:  # noqa: PLR2004 - magic numbers are ok in this case
        dust_flat = np.squeeze(dust_flat, axis=0)

    if stokes.i.shape != dust_flat.shape:
        raise InvalidMeasurementDataException(
            f"Measurement geometry {stokes.i.shape} is incompatible with "
            f"flat-field geometry {dust_flat.shape}: "
            "cannot apply flat-field correction",
        )

    si_corrected = _desmile(stokes.i / dust_flat, offset_map)
    sq_corrected = _correct_channel(stokes.q, "Q", stokes.i.shape, offset_map)
    su_corrected = _correct_channel(stokes.u, "U", stokes.i.shape, offset_map)
    sv_corrected = _correct_channel(stokes.v, "V", stokes.i.shape, offset_map)

    logger.debug("Flat-field and smile correction applied")

    return StokesParameters(
        i=si_corrected,
        q=sq_corrected,
        u=su_corrected,
        v=sv_corrected,
    )


def _correct_channel(
    channel: np.ndarray,
    name: str,
    image_shape: tuple[int, ...],
    offset_map: OffsetMap,
) -> np.ndarray:
    # z3rework.pro writes BYTARR(2,2) for unmeasured Stokes channels; any
    # channel not matching the image geometry is not real Stokes data and is
    # passed through untouched.
    if channel.shape != image_shape:
        logger.warning(
            "Passing unmeasured Stokes placeholder channel through uncorrected",
            channel=name,
            channel_shape=channel.shape,
            image_shape=image_shape,
        )
        return channel
    return _desmile(channel, offset_map)


def _desmile(data: np.ndarray, offset_map: OffsetMap) -> np.ndarray:
    """Apply smile correction to a single 2D array."""
    interpolator = SmileInterpolator(offset_map, data, mod_state=0)
    desmiled = interpolator.run()
    result = desmiled.result
    if result is None:
        logger.error("Smile correction produced no result", data_shape=data.shape)
        raise SmileCorrectionException("Smile correction produced no result")
    return result
