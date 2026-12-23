import pytest
from app.sql_service import validate_sql


@pytest.mark.parametrize('query',[
    'SELECT COUNT(*) FROM silver',
    'SELECT current_timestamp() - MAX(event_ts) AS age FROM silver',
    'SELECT current_date() FROM silver',
    'SELECT COUNT(DISTINCT user_id) FROM silver',
    'SELECT COUNT(*) FROM silver VERSION AS OF 0',
    'SELECT event_type, SUM(events) FROM gold GROUP BY event_type',
])
def test_paper_selects(query):
    assert validate_sql(query)==query


@pytest.mark.parametrize('query',[
    'DROP TABLE silver','SELECT 1; SELECT 2',
    "SELECT * FROM read_csv('/etc/passwd')",
    "SELECT java_method('java.lang.Runtime','getRuntime')",
    'SELECT * FROM duckdb_settings()', 'SELECT * FROM other',
])
def test_native_sql_rejects_side_effects(query):
    with pytest.raises(ValueError):validate_sql(query)


def test_paper_freshness_interval_serialization():
    from datetime import timedelta
    from app.sql_service import json_default
    assert json_default(timedelta(seconds=65))=='0:01:05'
