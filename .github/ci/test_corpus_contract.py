"""The compatibility harness must not interpret an API failure as success."""
import importlib.util
from pathlib import Path
import subprocess
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location(
    "corpus_run", Path(__file__).resolve().parents[2] / "test/e2e/corpus/run.py"
)
corpus = importlib.util.module_from_spec(spec)
spec.loader.exec_module(corpus)


class CorpusContractTests(unittest.TestCase):
    def test_compose_ps_formats(self):
        for text in ('[{"Service":"db"},{"Service":"app"}]', '{"Service":"db"}\n{"Service":"app"}\n'):
            with self.subTest(text=text):
                self.assertEqual(corpus.compose_services(subprocess.CompletedProcess([], 0, text, "")),
                                 ["app", "db"])

    def test_failed_ps_is_not_empty_project(self):
        with self.assertRaises(RuntimeError):
            corpus.compose_services(subprocess.CompletedProcess([], 1, "", "API unavailable"))

    def test_object_inventory_requires_success_and_valid_json(self):
        for result in (subprocess.CompletedProcess([], 1, "", "API unavailable"),
                       subprocess.CompletedProcess([], 0, "", ""),
                       subprocess.CompletedProcess([], 0, "{}", "")):
            with self.subTest(result=result), patch.object(corpus, "kubectl", return_value=result):
                with self.assertRaises((RuntimeError, ValueError, KeyError)):
                    corpus.managed_objects()

    def test_object_inventory_keeps_uid(self):
        result = subprocess.CompletedProcess([], 0,
            '{"items":[{"kind":"PersistentVolumeClaim","metadata":{"name":"db","uid":"original"}}]}', "")
        with patch.object(corpus, "kubectl", return_value=result):
            self.assertEqual(corpus.managed_objects(), {("PersistentVolumeClaim", "db", "original")})
