"""DAG structure check. Runs only where Airflow is installed, such as the local
Airflow virtual environment; CI and the API environment skip it."""

import importlib.util
from pathlib import Path
import unittest

AIRFLOW_INSTALLED = importlib.util.find_spec("airflow") is not None


@unittest.skipUnless(AIRFLOW_INSTALLED, "Airflow is not installed in this environment")
class BronzeDagTest(unittest.TestCase):
    def test_dag_is_event_driven_and_loads_bronze(self):
        path = Path(__file__).parent / "dags" / "authorization_batch_bronze.py"
        spec = importlib.util.spec_from_file_location("authorization_batch_bronze", path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)

        dag = module.authorization_batch_bronze_dag
        self.assertEqual(dag.dag_id, "authorization_batch_bronze")
        self.assertFalse(dag.timetable.can_be_scheduled)
        self.assertEqual(list(dag.task_dict), ["load_bronze"])
        self.assertIn("batch_id", dag.params)


if __name__ == "__main__":
    unittest.main()
