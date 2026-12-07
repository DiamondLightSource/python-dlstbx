from __future__ import annotations

import numpy as np
import pytest

pytest.importorskip("resonet")

from dlstbx.services.resonet_resolution import _normalise_raw  # noqa: E402


@pytest.mark.parametrize("dtype", [np.uint16, np.uint32])
def test_normalise_raw_maps_eiger_sentinels_and_keeps_counts(dtype):
    top = np.iinfo(dtype).max
    raw = np.zeros((8, 8), dtype=dtype)
    raw[:, 4] = top  # module gap stripe
    raw[1, 1] = top - 1  # defective pixel
    raw[2, 2] = 40000  # would wrap negative under int16
    if dtype == np.uint32:
        raw[3, 3] = 70000  # would wrap to a small positive under int16

    out = _normalise_raw(raw)

    assert out.dtype == np.float32
    assert np.all(out[:, 4] == -1)
    assert out[1, 1] == -2
    assert out[2, 2] == 40000
    if dtype == np.uint32:
        assert out[3, 3] == 70000
    # ResoNet default mask (raw >= 0) excludes exactly the sentinels
    mask = out >= 0
    assert not mask[:, 4].any()
    assert not mask[1, 1]
    assert mask[2, 2]


def test_normalise_raw_passes_through_dxtbx_signed_data():
    raw = np.array([[-1, -2, 5, 100000]], dtype=np.int32)
    out = _normalise_raw((raw,))
    np.testing.assert_array_equal(out, raw.astype(np.float32))
