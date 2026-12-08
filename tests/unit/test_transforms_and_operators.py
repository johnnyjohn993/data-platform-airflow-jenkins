import sqlite3

import pytest
from custom_operators.row_count_operator import RowCountCheckOperator
from include.utils.transforms import clean_and_calculate_net


def test_clean_and_calculate_net_filters_invalid_rows():
    sample = [
        {"order_id": 1, "order_date": "2026-01-01", "gross_amount": 100.0},
        {"order_id": 2, "order_date": "2026-01-01", "gross_amount": -25.0},
        {"order_id": 3, "order_date": "", "gross_amount": 50.0},
    ]
    result = clean_and_calculate_net(sample, tax_rate=0.10)
    assert result == [{"order_id": 1, "order_date": "2026-01-01", "net_amount": 90.0}]


def test_row_count_operator_passes_and_fails(tmp_path):
    db_file = str(tmp_path / "test.db")
    with sqlite3.connect(db_file) as conn:
        conn.execute("CREATE TABLE summary (id INTEGER)")
        conn.execute("INSERT INTO summary VALUES (1)")

    pass_op = RowCountCheckOperator(
        task_id="pass_check",
        db_path=db_file,
        table_name="summary",
        min_rows=1,
    )
    assert pass_op.execute(context={}) == 1

    fail_op = RowCountCheckOperator(
        task_id="fail_check",
        db_path=db_file,
        table_name="summary",
        min_rows=2,
    )
    with pytest.raises(ValueError, match="Data quality check failed"):
        fail_op.execute(context={})