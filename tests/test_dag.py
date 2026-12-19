"""DAG structure checks. Run only where Airflow is installed, such as the local
Airflow virtual environment; CI and the API environment skip them."""

import importlib.util
from pathlib import Path
import sys
import unittest

AIRFLOW_INSTALLED = importlib.util.find_spec("airflow") is not None
DAGS = Path(__file__).resolve().parent.parent / "dags"


def load_dag_module(name):
    if str(DAGS) not in sys.path:
        sys.path.insert(0, str(DAGS))
    spec = importlib.util.spec_from_file_location(name, DAGS / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@unittest.skipUnless(AIRFLOW_INSTALLED, "Airflow is not installed in this environment")
class BatchDagTest(unittest.TestCase):
    def setUp(self):
        self.dag = load_dag_module("authorization_batch_bronze").authorization_batch_bronze_dag

    def test_dag_is_event_driven_and_runs_bronze_then_silver(self):
        self.assertEqual(self.dag.dag_id, "authorization_batch_bronze")
        self.assertFalse(self.dag.timetable.can_be_scheduled)
        self.assertIn("batch_id", self.dag.params)
        self.assertEqual(
            set(self.dag.task_dict),
            {
                "load_bronze", "build_silver", "evaluate_quality", "review_low_volume",
                "record_review", "ready_for_publication", "publish_gold", "refresh_tableau_extract",
            },
        )
        self.assertEqual(self.dag.task_dict["load_bronze"].downstream_task_ids, {"build_silver"})
        self.assertEqual(
            self.dag.task_dict["evaluate_quality"].downstream_task_ids,
            {"review_low_volume", "ready_for_publication"},
        )

    def test_low_volume_waits_for_a_reviewer_before_publication(self):
        from airflow.providers.standard.operators.hitl import HITLOperator

        review = self.dag.task_dict["review_low_volume"]
        self.assertIsInstance(review, HITLOperator)
        self.assertEqual(review.options, ["Approve", "Reject"])
        self.assertEqual(list(review.serialized_params), ["comment"])
        self.assertEqual(review.retries, 0)
        self.assertEqual(review.downstream_task_ids, {"record_review"})
        publication = self.dag.task_dict["ready_for_publication"]
        self.assertEqual(publication.upstream_task_ids, {"evaluate_quality", "record_review"})
        self.assertEqual(publication.trigger_rule, "none_failed_min_one_success")
        self.assertEqual(publication.downstream_task_ids, {"publish_gold"})
        self.assertEqual(self.dag.task_dict["publish_gold"].trigger_rule, "all_success")

    def test_tableau_extract_is_rebuilt_at_the_end_of_every_run(self):
        extract = self.dag.task_dict["refresh_tableau_extract"]
        self.assertEqual(extract.upstream_task_ids, {"publish_gold"})
        # A rejected or skipped publication still refreshes the health dashboard.
        self.assertEqual(extract.trigger_rule, "all_done")

    def test_tasks_retry_and_email_after_the_last_attempt(self):
        from pipeline_common import notify_failure

        for task in self.dag.tasks:
            expected_retries = 0 if task.task_id == "review_low_volume" else 3
            self.assertEqual(task.retries, expected_retries, task.task_id)
            self.assertTrue(task.retry_exponential_backoff, task.task_id)
            callbacks = task.on_failure_callback
            callbacks = callbacks if isinstance(callbacks, list) else [callbacks]
            self.assertIn(notify_failure, callbacks, task.task_id)

    def test_rejected_batch_is_not_retried(self):
        from airflow.sdk.exceptions import AirflowFailException
        from pipeline_common import RejectedBatch

        self.assertTrue(issubclass(RejectedBatch, AirflowFailException))


@unittest.skipUnless(AIRFLOW_INSTALLED, "Airflow is not installed in this environment")
class ArrivalDagTest(unittest.TestCase):
    def test_runs_every_morning_in_sao_paulo(self):
        dag = load_dag_module("authorization_arrival_check").authorization_arrival_check_dag
        self.assertEqual(dag.dag_id, "authorization_arrival_check")
        self.assertTrue(dag.timetable.can_be_scheduled)
        self.assertEqual(dag.timetable.expression, "0 7 * * *")
        self.assertEqual(str(dag.timetable.timezone), "America/Sao_Paulo")
        self.assertFalse(dag.catchup)
        self.assertEqual(list(dag.task_dict), ["check_previous_day"])


if __name__ == "__main__":
    unittest.main()
