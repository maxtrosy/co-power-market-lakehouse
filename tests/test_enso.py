import pandas as pd

from copower.analysis.enso import label_persistent_episodes


def test_enso_phase_requires_five_consecutive_seasons() -> None:
    frame = pd.DataFrame(
        {
            "timestamp": pd.date_range("2023-01-01", periods=7, freq="MS"),
            "oni": [0.6, 0.7, 0.8, 0.9, 1.0, 0.4, 0.7],
        }
    )
    labeled = label_persistent_episodes(frame)
    assert labeled.enso_phase.tolist() == ["warm"] * 5 + ["neutral"] * 2
