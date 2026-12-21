import pytest
from pydantic import ValidationError

from adagio.model.task import ArchiveCollectionInputVal
from adagio.executors.task_contract import map_collection
from adagio.cli.task_exec import _stage_remote_inputs
from adagio.executors.base import TaskEnvironmentSpec, TaskExecutionResult
from adagio.executors.serial_runner import SerialExecutionState
from adagio.executors.task_environments import TaskEnvironmentExecutor
from adagio.model.task import PluginActionTask


def test_named_members_retain_order_and_labels_when_staged():
    paths = {"z": "/first", "a": "/second"}
    spec, _ = _stage_remote_inputs({"archive_collection_inputs": {"stages": paths}})
    assert list(spec["archive_collection_inputs"]["stages"].items()) == list(paths.items())
    assert map_collection(["one", "two"], str.upper) == ["ONE", "TWO"]
    assert list(map_collection(paths, str.upper).items()) == [("z", "/FIRST"), ("a", "/SECOND")]


@pytest.mark.parametrize("keys", [["duplicate", "duplicate"], ["x", ""], ["x", "bad key"]])
def test_invalid_named_bindings_are_rejected(keys):
    with pytest.raises(ValidationError, match="keys"):
        ArchiveCollectionInputVal.model_validate({
            "kind": "archive-collection", "style": "named",
            "items": [{"key": key, "id": str(i)} for i, key in enumerate(keys)],
        })


class _Resolver:
    def resolve(self, *, task):  # noqa: ANN001
        return TaskEnvironmentSpec(kind="recording", reference="recording")


class _Launcher:
    kind = "recording"
    request = None

    def launch(self, *, environment, request, console=None):  # noqa: ANN001
        self.request = request
        return TaskExecutionResult(outputs={})


def _request_for(inputs, scope, tmp_path, missing=()):
    launcher = _Launcher()
    executor = TaskEnvironmentExecutor(
        environment_resolver=_Resolver(), launchers={launcher.kind: launcher}
    )
    task = PluginActionTask.model_validate({
        "id": "task-1", "kind": "plugin-action", "plugin": "demo", "action": "merge",
        "inputs": inputs, "parameters": {}, "outputs": {},
    })
    state = SerialExecutionState(
        cwd=tmp_path, work_path=tmp_path, params={}, scope=scope, cache_config=None,
        missing_optional_ids=set(missing),
    )
    executor._resolve_task(task, state, None)
    return launcher.request.archive_collection_inputs


def test_builder_bindings_keep_named_keys_and_list_order(tmp_path):
    scope = {"x": "/x.qza", "y": "/y.qza"}
    items = [{"key": "raw", "id": "x"}, {"key": "filtered", "id": "y"}]
    named = {"tables": {"kind": "archive-collection", "style": "named", "items": items}}
    assert _request_for(named, scope, tmp_path)["tables"] == {"raw": "/x.qza", "filtered": "/y.qza"}
    listed = {"tables": {"kind": "archive-collection", "style": "list", "items": items}}
    assert _request_for(listed, scope, tmp_path)["tables"] == ["/x.qza", "/y.qza"]


@pytest.mark.parametrize("style", ["named", "list"])
def test_a_collection_with_every_member_absent_is_left_to_the_action_default(style, tmp_path):
    items = [{"key": "raw", "id": "x"}, {"key": "filtered", "id": "y"}]
    inputs = {"tables": {"kind": "archive-collection", "style": style, "items": items}}
    assert _request_for(inputs, {}, tmp_path, missing=["x", "y"]) == {}
    assert _request_for(inputs, {"y": "/y.qza"}, tmp_path, missing=["x"])["tables"] == (
        {"filtered": "/y.qza"} if style == "named" else ["/y.qza"]
    )
