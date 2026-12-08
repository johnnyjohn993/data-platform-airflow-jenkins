import sqlite3

from airflow.models.baseoperator import BaseOperator


class RowCountCheckOperator(BaseOperator):
    """Fails the task if the target SQLite warehouse table has fewer than min_rows."""

    template_fields = ("db_path", "table_name")

    def __init__(self, db_path: str, table_name: str, min_rows: int = 1, **kwargs):
        super().__init__(**kwargs)
        self.db_path = db_path
        self.table_name = table_name
        self.min_rows = int(min_rows)

    def execute(self, context):
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute(f"SELECT COUNT(*) FROM {self.table_name}")
            row_count = cursor.fetchone()[0]

        self.log.info(
            "Table %s contains %s rows (minimum: %s)",
            self.table_name,
            row_count,
            self.min_rows,
        )
        if row_count < self.min_rows:
            raise ValueError(
                f"Data quality check failed: {self.table_name} has {row_count} rows, "
                f"expected at least {self.min_rows}."
            )
        return row_count