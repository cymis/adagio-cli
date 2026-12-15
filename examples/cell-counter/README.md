# Three-sample cell counter

A small plugin for watching per-sample progress in Adagio. `square_samples` and `add_one` are Rachis mapped methods over a sample axis: the plugin declares the axis, and Rachis splits each action into one cell per sample. `sum_samples` is an ordinary action that takes the whole artifact, with an optional second artifact to add to the total.

The input is a two-column TSV file with a sample ID and an integer per row. Given 1, 2 and 3, `square_samples` produces 1, 4 and 9, and `add_one` produces 2, 5 and 10.

## How Adagio runs it

Adagio runs every action in its own environment, one action after another. Inside that environment it calls the action through Rachis, which runs the samples in parallel with its own default worker settings. Adagio reports the cells Rachis has planned, finished and failed, so each node shows a counter such as `2/3`. An action that is not mapped runs as one unit and shows no counter.

## Run the example

`pipeline.adg` connects **Square samples → Add one**. `four-node.adg` repeats the pair, and its final artifact, `incremented_again.qza`, contains 5, 26 and 101.

The demo pins Rachis `2027.1.0a1`. Run these commands from the CLI checkout, in an environment that has Rachis and Conda available.

```sh
python -m pip install -e . -e examples/cell-counter
demo_dir="$(mktemp -d)"
python examples/cell-counter/prepare_inputs.py "$demo_dir"
adagio run --pipeline examples/cell-counter/four-node.adg \
  --config "$demo_dir/config.json" \
  --input-samples "$demo_dir/samples.qza" \
  --cache-dir "$demo_dir/cache" \
  --output-dir "$demo_dir/outputs" --no-reuse
```

The preparation command also writes `qapi.json` for registering the plugin in Adagio.

To run each action in a container instead, build an image that has the plugin installed and name it in the config:

```toml
version = 1

[plugins.adagio_cell_demo]
kind = "docker"
image = "adagio-cell-demo:rachis-2027.1.0a1"
```

## Tests

The integration tests cover the counts for a mapped action, a failed cell, an empty axis, whole-node reuse, a second action reading the first one's saved output, an action that is not mapped, and a plugin registered with an underscore in its name. Run them with the local Parsl configuration, which uses threads.

```sh
QIIME2_CONFIG="$PWD/tests/integration/cell-progress-parsl.toml" \
  python tests/integration/mapped_cell_progress.py
```

They also cover reuse on a second run for an action whose optional input is left unconnected, an action whose function declares a parameter before an input, and an action from a plugin registered with an underscore in its name.
