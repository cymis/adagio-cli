"""A Collection[...] output saved by one task must load, keyed, in the next.

The fakes follow Rachis's on-disk layout: ``ResultCollection.save`` writes a
folder of member archives plus a ``.order`` file, and ``Artifact.load`` refuses
a folder the way the real one does.
"""

import os
import sys
import types
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace

import pytest

from adagio.cli.task_exec import _run_task
from adagio.executors.task_contract import read_json_file


class FakeArtifact:
    def __init__(self, label: str) -> None:
        self.label = label

    @classmethod
    def load(cls, path: str) -> "FakeArtifact":
        if os.path.isdir(path):
            # Rachis opens an unzipped artifact folder, but not a collection folder.
            if not Path(path, "VERSION").is_file():
                raise ValueError(
                    "Archive does not contain a correctly formatted VERSION file."
                )
            return cls(Path(path, "label").read_text(encoding="utf-8"))
        return cls(Path(path).read_text(encoding="utf-8"))

    def save(self, destination: str) -> str:
        path = f"{destination}.qza"
        Path(path).write_text(self.label, encoding="utf-8")
        return path


class FakeResultCollection:
    def __init__(self, members: dict) -> None:
        self.members = members

    @classmethod
    def load(cls, directory: str) -> "FakeResultCollection":
        order = Path(directory, ".order").read_text(encoding="utf-8").splitlines()
        return cls(
            {key: FakeArtifact.load(os.path.join(directory, f"{key}.qza")) for key in order}
        )

    def items(self):  # noqa: ANN201
        return self.members.items()

    def save(self, directory: str) -> str:
        os.makedirs(directory)
        for key, member in self.members.items():
            member.save(os.path.join(directory, key))
        Path(directory, ".order").write_text(
            "".join(f"{key}\n" for key in self.members), encoding="utf-8"
        )
        return directory


class PartitionAction:
    signature = SimpleNamespace(parameters={})

    def __call__(self, **kwargs):  # noqa: ANN003
        # Keys deliberately out of alphabetical order, so order is observable.
        members = {key: FakeArtifact(key) for key in ("zeta", "alpha", "mid")}
        return SimpleNamespace(partitioned=FakeResultCollection(members))


class CompareAction:
    signature = SimpleNamespace(parameters={})

    def __init__(self) -> None:
        self.received: dict = {}

    def __call__(self, **kwargs):  # noqa: ANN003
        self.received = kwargs
        return SimpleNamespace(summary=FakeArtifact("summary"))


class FakePool:
    def save(self, member: FakeArtifact) -> FakeArtifact:
        return FakeArtifact(f"cached:{member.label}")


class FakeCache:
    named_pool = None

    def __init__(self, path: str) -> None:
        self.process_pool = FakePool()

    def __enter__(self) -> "FakeCache":
        return self

    def __exit__(self, *exc) -> None:  # noqa: ANN002
        return None


@pytest.fixture
def compare(monkeypatch: pytest.MonkeyPatch) -> CompareAction:
    compare_action = CompareAction()
    plugins = {
        "types": SimpleNamespace(actions={"partition": PartitionAction()}),
        "read-qc": SimpleNamespace(actions={"compare": compare_action}),
    }
    # The worker imports the framework as qiime2 today and as rachis later.
    for name in ("qiime2", "rachis"):
        module = types.ModuleType(name)
        module.Artifact = FakeArtifact
        module.Cache = FakeCache
        module.Metadata = object
        sdk = types.ModuleType(f"{name}.sdk")
        sdk.PluginManager = lambda: SimpleNamespace(plugins=plugins)
        sdk.ResultCollection = FakeResultCollection
        monkeypatch.setitem(sys.modules, name, module)
        monkeypatch.setitem(sys.modules, f"{name}.sdk", sdk)
    monkeypatch.setattr(
        "adagio.cli.task_exec.action_output_context", nullcontext
    )
    return compare_action


def _spec(tmp_path: Path, *, action: str, archive_inputs: dict, output: str, cache: bool) -> dict:
    return {
        "plugin": "read-qc" if action == "compare" else "types",
        "action": action,
        "archive_inputs": archive_inputs,
        "outputs": {output: str(tmp_path / f"{action}_{output}")},
        "result_manifest": str(tmp_path / f"{action}_results.json"),
        "cache_path": str(tmp_path / "cache") if cache else None,
    }


@pytest.mark.parametrize("cache", [False, True])
def test_collection_output_feeds_next_task_with_keys_in_order(
    tmp_path: Path, compare: CompareAction, cache: bool
) -> None:
    _run_task(
        _spec(tmp_path, action="partition", archive_inputs={}, output="partitioned", cache=cache)
    )
    saved = read_json_file(tmp_path / "partition_results.json")["outputs"]["partitioned"]
    assert os.path.isdir(saved)

    _run_task(
        _spec(
            tmp_path,
            action="compare",
            archive_inputs={"read_sets": saved},
            output="summary",
            cache=cache,
        )
    )

    read_sets = compare.received["read_sets"]
    prefix = "cached:" if cache else ""
    assert {key: member.label for key, member in read_sets.items()} == {
        "zeta": f"{prefix}zeta",
        "alpha": f"{prefix}alpha",
        "mid": f"{prefix}mid",
    }
    assert list(read_sets) == ["zeta", "alpha", "mid"]


def test_unzipped_artifact_folder_still_loads_as_one_artifact(
    tmp_path: Path, compare: CompareAction
) -> None:
    # e.g. a cache's data/<uuid> folder: an artifact, not a collection.
    artifact_dir = tmp_path / "data" / "uuid"
    artifact_dir.mkdir(parents=True)
    (artifact_dir / "VERSION").write_text("QIIME 2\narchive: 7\n", encoding="utf-8")
    (artifact_dir / "label").write_text("unzipped", encoding="utf-8")

    _run_task(
        _spec(
            tmp_path,
            action="compare",
            archive_inputs={"read_sets": str(artifact_dir)},
            output="summary",
            cache=False,
        )
    )

    assert compare.received["read_sets"].label == "unzipped"
