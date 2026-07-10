import os

import pytest
from airflow.models import DagBag

DAGS_FOLDER = os.path.join(os.path.dirname(__file__), "..", "dags")


@pytest.fixture(scope="module")
def dag_bag() -> DagBag:
    return DagBag(dag_folder=DAGS_FOLDER, include_examples=False)


def test_no_import_errors(dag_bag: DagBag) -> None:
    assert not dag_bag.import_errors, f"DAG import failures: {dag_bag.import_errors}"


def test_at_least_one_dag_loaded(dag_bag: DagBag) -> None:
    assert len(dag_bag.dags) > 0


def test_dags_have_tags(dag_bag: DagBag) -> None:
    for dag_id, dag in dag_bag.dags.items():
        assert dag.tags, f"{dag_id} has no tags"


def test_dags_have_retries_configured(dag_bag: DagBag) -> None:
    for dag_id, dag in dag_bag.dags.items():
        for dag_task in dag.tasks:
            retries = dag_task.retries
            assert retries is not None and retries > 0, f"{dag_id}.{dag_task.task_id} has no retries configured"


def test_dags_have_no_cycles(dag_bag: DagBag) -> None:
    for dag_id, dag in dag_bag.dags.items():
        dag.test_cycle()
