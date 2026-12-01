import h5py
import numpy as np
import pandas as pd

from dsm2ui import input_viewer


def test_qual_echo_channels_come_from_tidefile(tmp_path, monkeypatch):
    out = tmp_path / "output"
    out.mkdir()
    gate_dtype = [("name", "S16"), ("from_obj", "S16"), ("from_identifier", "S16"), ("to_node", "<i4")]
    flow_dtype = [("name", "S16"), ("node", "<i4"), ("sign", "<i4")]
    stage_dtype = [("name", "S16"), ("node", "<i4")]
    dtype = [("chan_no", "<i4"), ("length", "<i4"), ("manning", "<f8"), ("dispersion", "<f8"),
             ("upnode", "<i4"), ("downnode", "<i4"), ("dx", "<f8")]
    with h5py.File(out / "run.h5", "w") as h5:
        h5["hydro/input/channel"] = np.array([(1, 1000, 0.03, 360.0, 1, 2, 5000.0)], dtype=dtype)
        h5["hydro/input/gate"] = np.array([(b"g", b"channel", b"1", 2)], dtype=gate_dtype)
        h5["hydro/input/boundary_flow"] = np.array([(b"a", 5, 1), (b"b", 6, -1)], dtype=flow_dtype)
        h5["hydro/input/boundary_stage"] = np.array([(b"s", 7)], dtype=stage_dtype)
    echo = out / "qual_echo.inp"
    echo.write_text("")
    tables = {
        "TIDEFILE": pd.DataFrame({"START_DATE": ["runtime"], "END_DATE": ["length"], "FILE": ["./output/run.h5"]}),
        "NODE_CONCENTRATION": pd.DataFrame({
            "NAME": ["a", "b"], "NODE_NO": ["5", "5"], "VARIABLE": ["EC", "doc"],
            "FILLIN": ["last"] * 2, "FILE": ["constant"] * 2, "PATH": ["125", "3"],
        }),
    }
    monkeypatch.setattr(input_viewer, "load_echo_file", lambda path: tables)
    input_viewer._load_echo.cache_clear()
    try:
        channel = input_viewer._load_echo(str(echo))["CHANNEL"]
        assert list(channel.columns) == ["CHAN_NO", "LENGTH", "MANNING", "DISPERSION", "UPNODE", "DOWNNODE", "DX"]
        assert channel["DOWNNODE"].tolist() == [2]
        gate = input_viewer._load_echo(str(echo))["GATE"]
        assert gate.loc[0, "NAME"] == "g" and gate.loc[0, "FROM_OBJ"] == "channel"
        bc_names = input_viewer._load_wq_boundary_nodes(str(echo))
        assert bc_names == {5: {"a"}, 7: {"s"}}
        rows = input_viewer._load_node_concentrations(str(echo))
        assert [r["kind"] for r in rows[5]] == ["ec", "doc"]
        bc, other = input_viewer._split_wq_rows(rows[5], bc_names[5])
        assert [r["name"] for r in bc] == ["a"] and [r["name"] for r in other] == ["b"]
        assert input_viewer._split_wq_rows(rows[5], None) == ([], rows[5])
    finally:
        input_viewer._load_echo.cache_clear()
        input_viewer._load_node_concentrations.cache_clear()
        input_viewer._load_wq_boundary_nodes.cache_clear()
