"""The reuse lookup key lists arguments the way Rachis's provenance does."""

import sys
from types import ModuleType, SimpleNamespace

from adagio.cli import task_exec


def optional(default):
    return SimpleNamespace(has_default=lambda: True, default=default)


def test_key_has_every_input_then_every_parameter(monkeypatch):
    for name in ("rachis", "rachis.core", "rachis.core.type"):
        monkeypatch.setitem(sys.modules, name, ModuleType(name))
    signature_module = ModuleType("rachis.core.type.signature")
    signature_module.HashableInvocation = lambda plugin_action, arguments: (
        plugin_action,
        arguments,
    )
    monkeypatch.setitem(sys.modules, "rachis.core.type.signature", signature_module)

    # The action's function declares its parameter before its optional input.
    declared = ("samples", "start", "more_samples")
    signature = SimpleNamespace(
        inputs={
            "samples": SimpleNamespace(has_default=lambda: False),
            "more_samples": optional(None),
        },
        parameters={"start": optional(0)},
        collate_inputs=lambda **kwargs: kwargs,
        coerce_user_input=lambda **kwargs: {
            name: kwargs[name] for name in declared if name in kwargs
        },
    )
    action = SimpleNamespace(plugin_id="cell_demo", id="sum_samples", signature=signature)
    kwargs = {"samples": "artifact"}

    task_exec._materialize_defaults(action=action, kwargs=kwargs)

    assert task_exec._build_invocation(action=action, kwargs=kwargs) == (
        "cell-demo:sum_samples",
        [{"samples": "artifact"}, {"more_samples": None}, {"start": 0}],
    )
