import pendulum
from airflow.models import DagBag


def test_daily_revenue_pipeline_dry_run():
    dag_bag = DagBag(dag_folder="dags", include_examples=False)
    dag = dag_bag.get_dag("daily_revenue_pipeline")
    assert dag is not None

    dag_run = dag.test(execution_date=pendulum.datetime(2026, 1, 2, tz="UTC"))
    assert dag_run.state == "success"