from pathlib import Path

import numpy as np
import pytest

from irsol_data_pipeline.core.calibration.autocalibrate import (
    _prepare_mean_spectrum,
    calibrate_measurement,
)
from irsol_data_pipeline.core.models import StokesParameters
from irsol_data_pipeline.io import dat as dat_io


class TestAutocalibrate:
    @pytest.fixture
    def stokes(self, fixture_dir: Path) -> StokesParameters:
        return dat_io.read(fixture_dir / "5886_m14.dat")[0]

    def test_calibrate_measurement(self, stokes: StokesParameters):
        result = calibrate_measurement(stokes)
        assert pytest.approx(result.pixel_scale, rel=1e-5) == 0.023448466826962687
        assert pytest.approx(result.wavelength_offset, rel=1e-5) == 5872.047381861239
        assert (
            pytest.approx(result.pixel_scale_error, rel=1e-5) == 0.00017740790053598606
        )
        assert (
            pytest.approx(result.wavelength_offset_error, rel=1e-5)
            == 0.08647920052112987
        )
        assert result.reference_file == "ref_data5886_irsol.npy"

    def test_prepare_mean_spectrum_placeholder_v_keeps_all_rows(self) -> None:
        """A placeholder Stokes V must not filter any rows out of the mean
        spectrum."""
        # Rows 0 and 1 carry distinct weight so that dropping them is visible.
        si = np.array(
            [
                [4.0, 0.0, 0.0, 0.0],
                [0.0, 4.0, 0.0, 0.0],
                [0.0, 0.0, 1.0, 0.0],
                [0.0, 0.0, 0.0, 1.0],
            ],
        )
        sv = np.zeros((2, 2), dtype=np.uint8)

        simean = _prepare_mean_spectrum(si, sv)

        # All four I rows must contribute; no row may be dropped based on the
        # unmeasured placeholder V channel.
        assert simean.shape == (si.shape[1],)
        np.testing.assert_allclose(simean, [1.0, 1.0, 0.25, 0.25])
