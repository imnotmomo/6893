# Public dashboard source

This copy of [app.py](dashboard/app.py) matches the recorded c2 deployment (SHA-256 `4988db5ca4cd235bfcde5027cd9ebcc6075fbb41b49c1bcb280cb5b8a0e56515`). The earlier standalone viewer remains in [dashboard](../dashboard/).

## Offline checks

From the repository root, in a Python 3.12 virtual environment, run

```sh
python -m pip install streamlit==1.68.0 pandas==2.3.3 numpy==2.5.5 pyarrow==26.0.1 plotly==7.2.0
cd deployed/dashboard
python smoke_forecast.py
python -m unittest test_release
```

The smoke test uses two synthetic tools and a stubbed forecast summary. It checks ranking display, selection, navigation to Tool explorer, reset, Evaluation and historical mode. The release tests use temporary manifests and stub the bundle loader for fallback. These tests do not contact either server or validate the model benchmark.

## Running the integrated site

Full operation requires the matching c2 Python modules, including `dashboard/research_views.py` and `radar/{data_access,daily_activity,lab_access,forecast_freshness}.py`, and a validated release referenced by `RADAR_WEB_ROOT`. These dependencies and the publisher are outside this snapshot. The entry point alone cannot reproduce the seven-page service.

The November 24 validation record for study run `20261124T003622Z-5ac71900` reports zero mismatched weekly rows. The receiver recorded Radar run `20261124T003620Z-21f2cd` in release `20261124T012908232753Z-2c95bb23113a`. These identifiers refer to an earlier verified transfer, not a current health check.
