"""Run in a Rachis environment with examples/cell-counter installed."""

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from zipfile import ZipFile

from adagio_cell_demo import SampleValuesFormat, plugin
from rachis import Artifact
from rachis.sdk import PluginManager

from adagio.cli.task_exec import _run_task


def fail_second_sample(samples, delay_seconds):
    if samples == 2:
        raise ValueError("sample two failed")
    return samples * samples


class MappedProgressTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def task(self, values):
        source = self.root / "samples.tsv"
        source.write_text(values)
        artifact = Artifact.import_data(
            "CounterSamples", str(source), view_type=SampleValuesFormat
        )
        return {
            "plugin": "adagio-cell-demo",
            "action": "square_samples",
            "params": {"delay_seconds": 0},
            "archive_inputs": {"samples": artifact.save(str(self.root / "input.qza"))},
            "outputs": {"squares": str(self.root / "output.qza")},
            "result_manifest": str(self.root / "result.json"),
            "progress_path": str(self.root / "progress.jsonl"),
            "cache_path": str(self.root / "cache"),
            "recycle_pool": "cell-counter",
        }

    @staticmethod
    def snapshot(completed, total, failed=0):
        return {"total": total, "completed": completed, "failed": failed, "cached": 0}

    def run_counts(self, total):
        """Snapshots of a node whose cells all succeed, from submission to the end."""
        unplanned = self.snapshot(0, None)
        return [unplanned, *(self.snapshot(n, total) for n in range(total + 1))]

    def counts(self, filename="progress.jsonl"):
        lines = (self.root / filename).read_text().splitlines()
        return [
            event["cell_progress"]
            for line in lines
            if "cell_progress" in (event := json.loads(line))
        ]

    def test_completed_cells_and_whole_node_reuse(self):
        spec = self.task("s1\t1\ns2\t2\ns3\t3\n")
        _run_task(spec)
        self.assertEqual(self.counts(), self.run_counts(3))
        self.assertEqual(
            self.rows(self.root / "output.qza"), [b"s1\t1", b"s2\t4", b"s3\t9"]
        )
        (self.root / "progress.jsonl").unlink()
        _run_task(spec)
        self.assertTrue(json.loads((self.root / "result.json").read_text())["reused"])
        self.assertEqual(self.counts(), [])

    def test_failed_cell_is_counted_apart_from_completed_cells(self):
        spec = self.task("s1\t1\ns2\t2\ns3\t3\n")
        with (
            patch.object(
                plugin.methods["square_samples"], "_callable", fail_second_sample
            ),
            self.assertRaisesRegex(RuntimeError, "sample two failed"),
        ):
            _run_task(spec)
        counts = self.counts()
        self.assertEqual(counts[:2], [self.snapshot(0, None), self.snapshot(0, 3)])
        # The other two samples still run to completion.
        self.assertEqual(counts[-1], self.snapshot(2, 3, failed=1))
        self.assertEqual(len(counts), 5)
        self.assertFalse((self.root / "output.qza").exists())

    def test_each_cell_is_reported_before_the_next_one_starts(self):
        seen = []

        def record_then_square(samples, delay_seconds):
            seen.append(self.counts()[-1])
            return samples * samples

        with patch.object(
            plugin.methods["square_samples"], "_callable", record_then_square
        ):
            _run_task(self.task("s1\t1\ns2\t2\ns3\t3\n"))
        self.assertEqual(seen, [self.snapshot(n, 3) for n in range(3)])

    def test_empty_axis(self):
        _run_task(self.task(""))
        self.assertEqual(self.counts(), self.run_counts(0))

    def test_plugin_registered_with_an_underscore_in_its_name(self):
        # Rachis's own lookup by name turns every underscore into a hyphen.
        registered = {"cell_demo": plugin}
        with patch.dict(PluginManager().plugins, registered, clear=True):
            _run_task({**self.task("s1\t1\ns2\t2\n"), "plugin": "cell_demo"})
        self.assertEqual(self.counts(), self.run_counts(2))

    def rows(self, archive):
        with ZipFile(archive) as result:
            data = next(
                name for name in result.namelist() if name.endswith("/data/samples.tsv")
            )
            return sorted(result.read(data).splitlines())

    def next_task(self, action, input_name, outputs, **overrides):
        """A second action, run on its own, that reads the first action's saved output."""
        return {
            **self.task("s1\t1\ns2\t2\ns3\t3\n"),
            "action": action,
            "archive_inputs": {input_name: str(self.root / "output.qza")},
            "outputs": {outputs: str(self.root / "next.qza")},
            "result_manifest": str(self.root / "next.json"),
            "progress_path": str(self.root / "next.jsonl"),
            **overrides,
        }

    def test_next_action_reads_the_saved_output_and_counts_its_own_cells(self):
        _run_task(self.task("s1\t1\ns2\t2\ns3\t3\n"))
        _run_task(self.next_task("add_one", "squares", "incremented"))
        self.assertEqual(self.counts("next.jsonl"), self.run_counts(3))
        self.assertEqual(
            self.rows(self.root / "next.qza"), [b"s1\t2", b"s2\t5", b"s3\t10"]
        )

    def test_whole_artifact_action_reports_no_cells(self):
        _run_task(self.task("s1\t1\ns2\t2\ns3\t3\n"))
        _run_task(self.next_task("sum_samples", "samples", "total", params={}))
        self.assertEqual(self.counts("next.jsonl"), [])
        self.assertEqual(self.rows(self.root / "next.qza"), [b"total\t14"])

    def reused_on_second_run(self, spec):
        _run_task(spec)
        _run_task(spec)
        return json.loads(Path(spec["result_manifest"]).read_text())["reused"]

    def test_action_of_a_plugin_named_with_an_underscore_is_reused(self):
        # Provenance records the name a plugin registered under.
        with patch.object(plugin, "name", "adagio_cell_demo"):
            self.assertTrue(self.reused_on_second_run(self.task("s1\t1\ns2\t2\n")))

    def test_action_with_an_unconnected_optional_input_is_reused(self):
        _run_task(self.task("s1\t1\ns2\t2\ns3\t3\n"))
        spec = self.next_task("sum_samples", "samples", "total", params={})
        self.assertTrue(self.reused_on_second_run(spec))

    def test_action_with_a_parameter_listed_before_an_input_is_reused(self):
        first = self.task("s1\t1\ns2\t2\ns3\t3\n")
        _run_task(first)
        spec = self.next_task(
            "sum_samples",
            "samples",
            "total",
            params={"start": 5},
            archive_inputs={
                "samples": str(self.root / "output.qza"),
                "more_samples": first["archive_inputs"]["samples"],
            },
        )
        self.assertTrue(self.reused_on_second_run(spec))
        self.assertEqual(self.rows(self.root / "next.qza"), [b"total\t25"])


if __name__ == "__main__":
    unittest.main()
