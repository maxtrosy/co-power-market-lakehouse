from io import StringIO

import pandas as pd

from copower.analysis.enso import SEASONS, fetch_oni, label_persistent_episodes


def test_enso_phase_requires_five_consecutive_seasons() -> None:
    frame = pd.DataFrame(
        {
            "timestamp": pd.date_range("2023-01-01", periods=7, freq="MS"),
            "oni": [0.6, 0.7, 0.8, 0.9, 1.0, 0.4, 0.7],
        }
    )
    labeled = label_persistent_episodes(frame)
    assert labeled.enso_phase.tolist() == ["warm"] * 5 + ["neutral"] * 2


def test_fetch_oni_parses_td_only_table_with_repeated_headers() -> None:
    header = (
        "<tr><td><p><strong>Year</strong></p></td>"
        + "".join(f"<td><p><strong>{s}</strong></p></td>" for s in SEASONS)
        + "</tr>"
    )
    row_2015 = "<tr><td>2015</td>" + "".join(f"<td>{v}</td>" for v in range(12)) + "</tr>"
    row_2016 = "<tr><td>2016</td>" + "".join("<td>-0.5</td>" for _ in range(12)) + "</tr>"
    html = f"<html><body><table>{header}{row_2015}{header}{row_2016}</table></body></html>"
    oni = fetch_oni(StringIO(html))
    assert len(oni) == 24
    assert set(oni.year) == {2015, 2016}
    assert oni.loc[(oni.year == 2015) & (oni.season == "NDJ"), "oni"].item() == 11.0
