from streamlit.testing.v1 import AppTest

script = """
import pandas as pd
import streamlit as st
import app
app.forecast_summary = lambda frame, status: dict(
    forecast_issued_at='2026-12-11T23:49:00Z',
    target_window_start='2026-12-14', target_window_end_inclusive='2027-02-07',
    weekly_forecast_freshness='behind_time_eligible_week',
    outcome_window_complete_by_clock=False,
    weekly_inputs_from='2026-11-30', weekly_inputs_through='2026-12-06',
)
rows = pd.DataFrame({
    'tool_id': ['onnxruntime', 'peft'],
    'week_start': pd.to_datetime(['2026-11-30'] * 2),
    'model': ['histgb_composition'] * 2,
    'prediction': [.25, .15],
    'baseline_median_downloads': [100, 100],
    'predicted_median_downloads': [128, 116],
    'train_cutoff': pd.to_datetime(['2026-11-11'] * 2),
})
history = rows.assign(split='holdout', actual=[.2, .1])
features = rows.assign(downloads=[121, 119], release_count=0)
metrics = {'best_model': 'histgb_composition', 'results': [
    {'split': 'exploratory_2026', 'model': 'histgb_composition', 'mae': .12, 'precision_at_5': .74},
]}
page = st.radio('Explore', ['Radar', 'Tool explorer', 'Evaluation'], key='navigation')
if page == 'Radar':
    app.radar_page(features, history, rows, metrics, tool_page_name='Tool explorer')
elif page == 'Tool explorer':
    app.tool_page(features, history, metrics)
else:
    app.evaluation_page(history, metrics, {})
"""
app = AppTest.from_string(script, default_timeout=45).run()
assert not app.exception, list(app.exception)
assert app.selectbox(key='radar_detail_tool').value == 'onnxruntime'
assert any('Forecast window' in r.value for r in app.markdown)
assert len(app.get('plotly_chart')) == 1
assert app.dataframe[0].value.loc[0, 'Forecast change (%)'] == 28.0 or abs(app.dataframe[0].value.loc[0, 'Forecast change (%)'] - 28.0) < 1e-9
app.selectbox(key='radar_detail_tool').set_value('peft').run()
app.button[0].click().run()
assert not app.exception, list(app.exception)
assert app.radio(key='navigation').value == 'Tool explorer'
assert app.selectbox(key='detail_tool').value == 'peft'
assert any('+16.0%' in r.value for r in app.markdown)
app.selectbox(key='detail_tool').set_value('onnxruntime').run()
assert not app.exception, list(app.exception)
assert not any('+16.0%' in r.value for r in app.markdown)
app.radio(key='navigation').set_value('Evaluation').run()
assert not app.exception, list(app.exception)
assert any('Dashboard evaluation' in r.value for r in app.markdown)
assert any('CatBoost' in e.label for e in app.expander)
app.radio(key='navigation').set_value('Radar').run()
app.radio(key='prediction_view').set_value('Historical backtest').run()
assert not app.exception, list(app.exception)
assert any('Historical backtest' in c.value for c in app.caption)
print('Passed forecast presentation, navigation, selected forecast context, reset, historical view and evaluation.')
