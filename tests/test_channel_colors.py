import pandas as pd

from dsm2ui.input_viewer import _COLOR_BY, _COLORMAPS, _N_CLASSES, _channel_color_scales


def _chans(manning=(0.03,) * 4, dx=(5000,) * 4):
    return pd.DataFrame({
        "LENGTH": [1000, 2000, 3000, 100000], "MANNING": list(manning),
        "DISPERSION": [10, 20, 30, 40], "DX": list(dx),
    })


def test_one_color_per_channel_and_all_properties():
    scales = _channel_color_scales(_chans(manning=(0.02, 0.03, 0.035, 0.04), dx=(500, 1000, 2000, 5000)))
    assert set(scales) == {key for key, *_ in _COLOR_BY.values()}
    for by_map in scales.values():
        assert set(by_map) == {ck for ck, _ in _COLORMAPS.values()}
        for colors, legend in by_map.values():
            assert len(colors) == 4 and legend.count("<span style='width:22px") == _N_CLASSES


def test_outlier_is_clipped_and_constant_column_is_uniform():
    scales = _channel_color_scales(_chans())
    assert scales["manning"]["viridis"][0] == [scales["manning"]["viridis"][0][0]] * 4
    colors = scales["length"]["viridis"][0]
    assert colors[0] != colors[3]
