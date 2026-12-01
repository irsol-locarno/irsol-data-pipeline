"""Tests for flat-field / smile correction application.

Regression tests for issue #88: z3reduce stores unmeasured Stokes channels
as tiny ``BYTARR(2,2)`` placeholders (see ``z3rework.pro``); those must pass
through the correction unprocessed instead of crashing the smile
interpolator.
"""

from unittest.mock import patch

import numpy as np
import pytest
from spectroflat.smile import OffsetMap

from irsol_data_pipeline.core.correction.corrector import apply_correction
from irsol_data_pipeline.core.models import StokesParameters
from irsol_data_pipeline.exceptions import InvalidMeasurementDataException
from irsol_data_pipeline.io import dat as dat_io

# z3rework.pro writes BYTARR(2,2) for unmeasured Stokes channels.
PLACEHOLDER_SHAPE = (2, 2)


def _make_offset_map(rows: int, cols: int) -> OffsetMap:
    """Build a zero-shift offset map covering the given image geometry."""
    offset_map = OffsetMap()
    offset_map.map = np.zeros((1, rows, cols))
    offset_map.error = np.zeros((1, rows, cols))
    return offset_map


def _placeholder() -> np.ndarray:
    """Build a z3reduce-style unmeasured-channel placeholder array."""
    return np.zeros(PLACEHOLDER_SHAPE, dtype=np.uint8)


class TestApplyCorrection:
    """apply_correction must skip correction for unmeasured placeholder
    channels."""

    @pytest.mark.parametrize("flat_ndim", [2, 3])
    def test_placeholder_channel_passes_through(self, flat_ndim: int) -> None:
        """A (2,2) placeholder channel is returned untouched while measured
        channels are corrected."""
        rows, cols = 4, 1240
        rng = np.random.default_rng(0)
        si = rng.random((rows, cols))
        sq = rng.random((rows, cols))
        sv = rng.random((rows, cols))
        su = _placeholder()
        stokes = StokesParameters(i=si, q=sq, u=su, v=sv)
        flat_shape = (1, rows, cols) if flat_ndim == 3 else (rows, cols)
        dust_flat = np.full(flat_shape, 2.0)

        result = apply_correction(stokes, dust_flat, _make_offset_map(rows, cols))

        # The unmeasured channel must not be treated as real Stokes data.
        assert result.u.shape == PLACEHOLDER_SHAPE
        assert result.u.dtype == np.uint8
        np.testing.assert_array_equal(result.u, su)

        # Measured channels are corrected at the image geometry.
        assert result.i.shape == (rows, cols)
        assert result.q.shape == (rows, cols)
        assert result.v.shape == (rows, cols)
        np.testing.assert_allclose(result.i[:, 1:-1], (si / 2.0)[:, 1:-1], rtol=1e-9)
        np.testing.assert_allclose(result.q[:, 1:-1], sq[:, 1:-1], rtol=1e-9)
        np.testing.assert_allclose(result.v[:, 1:-1], sv[:, 1:-1], rtol=1e-9)

    def test_i_only_all_placeholders_pass_through(self) -> None:
        """I-only data (all of Q/U/V placeholders) gets I corrected without
        crashing."""
        rows, cols = 4, 1240
        si = np.random.default_rng(1).random((rows, cols))
        placeholders = [_placeholder() for _ in range(3)]
        stokes = StokesParameters(
            i=si,
            q=placeholders[0],
            u=placeholders[1],
            v=placeholders[2],
        )

        result = apply_correction(
            stokes,
            np.full((rows, cols), 2.0),
            _make_offset_map(rows, cols),
        )

        assert result.i.shape == (rows, cols)
        for name, placeholder in zip("quv", placeholders, strict=True):
            channel = getattr(result, name)
            assert channel.shape == PLACEHOLDER_SHAPE
            assert channel.dtype == np.uint8
            np.testing.assert_array_equal(channel, placeholder)

    @pytest.mark.parametrize("placeholder_name", ["q", "v"])
    def test_single_placeholder_channel_passes_through(
        self,
        placeholder_name: str,
    ) -> None:
        """A lone Q-only or V-only placeholder passes through while the other
        channels are corrected."""
        rows, cols = 4, 1240
        rng = np.random.default_rng(5)
        channels = {
            "i": rng.random((rows, cols)),
            "q": rng.random((rows, cols)),
            "u": rng.random((rows, cols)),
            "v": rng.random((rows, cols)),
        }
        placeholder = _placeholder()
        channels[placeholder_name] = placeholder

        result = apply_correction(
            StokesParameters(**channels),
            np.full((rows, cols), 2.0),
            _make_offset_map(rows, cols),
        )

        got = getattr(result, placeholder_name)
        assert got.shape == PLACEHOLDER_SHAPE
        assert got.dtype == np.uint8
        np.testing.assert_array_equal(got, placeholder)
        for name in "iquv":
            if name != placeholder_name:
                assert getattr(result, name).shape == (rows, cols)

    @pytest.mark.parametrize("bad_name", ["q", "u", "v"])
    @pytest.mark.parametrize(
        "bad_kind",
        ["wrong_geometry", "placeholder_shape_wrong_dtype"],
    )
    def test_non_sentinel_channel_raises(self, bad_name: str, bad_kind: str) -> None:
        """A channel that is neither image-shaped nor the (2,2) uint8 sentinel
        must raise a typed error instead of silently passing through."""
        rows, cols = 4, 1240
        rng = np.random.default_rng(6)
        channels = {
            "i": rng.random((rows, cols)),
            "q": rng.random((rows, cols)),
            "u": rng.random((rows, cols)),
            "v": rng.random((rows, cols)),
        }
        if bad_kind == "wrong_geometry":
            channels[bad_name] = rng.random((rows, 592))
        else:
            channels[bad_name] = np.zeros(PLACEHOLDER_SHAPE, dtype=np.float64)

        with pytest.raises(InvalidMeasurementDataException) as exc_info:
            apply_correction(
                StokesParameters(**channels),
                np.full((rows, cols), 2.0),
                _make_offset_map(rows, cols),
            )

        message = str(exc_info.value)
        assert f"Stokes {bad_name.upper()}" in message
        assert f"{channels[bad_name].shape}" in message
        assert f"{(rows, cols)}" in message

    def test_geometry_mismatch_raises_clear_error(self) -> None:
        """Measurement geometry that differs from the flat raises a typed error
        naming both shapes."""
        rows, meas_cols, flat_cols = 140, 592, 1240
        rng = np.random.default_rng(2)
        stokes = StokesParameters(
            i=rng.random((rows, meas_cols)),
            q=rng.random((rows, meas_cols)),
            u=rng.random((rows, meas_cols)),
            v=rng.random((rows, meas_cols)),
        )
        dust_flat = np.ones((rows, flat_cols))

        with pytest.raises(InvalidMeasurementDataException) as exc_info:
            apply_correction(stokes, dust_flat, _make_offset_map(rows, flat_cols))

        message = str(exc_info.value)
        assert "(140, 592)" in message
        assert "(140, 1240)" in message

    def test_measured_channels_all_corrected(self) -> None:
        """Full-IQUV measurements with matching geometry keep their corrected
        output."""
        rows, cols = 4, 1240
        rng = np.random.default_rng(3)
        channels = [rng.random((rows, cols)) for _ in range(4)]
        stokes = StokesParameters(
            i=channels[0], q=channels[1], u=channels[2], v=channels[3]
        )

        result = apply_correction(
            stokes,
            np.full((rows, cols), 2.0),
            _make_offset_map(rows, cols),
        )

        assert result.i.shape == (rows, cols)
        np.testing.assert_allclose(
            result.i[:, 1:-1],
            (channels[0] / 2.0)[:, 1:-1],
            rtol=1e-9,
        )
        for index, name in enumerate("quv", start=1):
            channel = getattr(result, name)
            assert channel.shape == (rows, cols)
            np.testing.assert_allclose(
                channel[:, 1:-1],
                channels[index][:, 1:-1],
                rtol=1e-9,
            )

    def test_i_only_dat_imported_and_corrected(self) -> None:
        """I-only SAVE content loads through the importer and corrects I
        without crashing."""
        rows, cols = 4, 1240
        si = np.random.default_rng(4).random((rows, cols)).astype(np.float32)
        placeholders = [_placeholder() for _ in range(3)]
        mock_data = {
            "si": si,
            "sq": placeholders[0],
            "su": placeholders[1],
            "sv": placeholders[2],
            "info": np.array([]),
        }
        with (
            patch(
                "irsol_data_pipeline.io.dat.importer.readsav",
                return_value=mock_data,
            ),
            patch(
                "irsol_data_pipeline.core.models.MeasurementMetadata.from_info_array",
                return_value=object(),
            ),
        ):
            stokes, _ = dat_io.read("/abs-path-to-dummy_i_only.dat")

        result = apply_correction(
            stokes,
            np.full((rows, cols), 2.0),
            _make_offset_map(rows, cols),
        )

        assert result.i.shape == (rows, cols)
        for name, placeholder in zip("quv", placeholders, strict=True):
            channel = getattr(result, name)
            assert channel.shape == PLACEHOLDER_SHAPE
            np.testing.assert_array_equal(channel, placeholder)
