from airflow.models import DagBag


def test_no_dag_import_errors():
    dag_bag = DagBag(dag_folder="dags", include_examples=False)
    assert len(dag_bag.import_errors) == 0, f"DAG import errors: {dag_bag.import_errors}"
    assert len(dag_bag.dags) > 0, "No DAGs were discovered in dags/"


def test_dag_governance_standards():
    dag_bag = DagBag(dag_folder="dags", include_examples=False)
    for dag_id, dag in dag_bag.dags.items():
        owner = dag.default_args.get("owner", "")
        retries = dag.default_args.get("retries", 0)
        assert dag.catchup is False, f"{dag_id}: catchup must be False"
        assert owner and owner.lower() != "airflow", (
            f"{dag_id}: must set a non-default owner"
        )
        assert retries >= 1, f"{dag_id}: retries must be at least 1"
        assert len(dag.tags) >= 1, (
            f"{dag_id}: must include at least one classification tag"
        )