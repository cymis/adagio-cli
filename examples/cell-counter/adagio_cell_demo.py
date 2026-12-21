"""A tiny sample-wise action with staggered work visible on the canvas."""

import time
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import Annotated

from rachis import Coord, ForEach
from rachis.plugin import Int, Plugin, Range, SemanticType, ValidationError, model


class SampleValuesFormat(model.TextFileFormat):
    def _validate_(self, level):
        seen = set()
        with self.open() as stream:
            for index, line in enumerate(stream, 1):
                try:
                    sample, value = line.rstrip("\n").split("\t")
                    int(value)
                except ValueError as error:
                    raise ValidationError(
                        f"Expected a sample ID and integer on line {index}"
                    ) from error
                if not sample or sample in seen:
                    raise ValidationError(
                        f"Empty or duplicate sample ID on line {index}"
                    )
                seen.add(sample)


SampleValuesDirectory = model.SingleFileDirectoryFormat(
    "SampleValuesDirectory", "samples.tsv", SampleValuesFormat
)
CounterSamples = SemanticType("CounterSamples")


class SampleAxis:
    def __init__(self, path, *, mode):
        with (Path(path) / "samples.tsv").open() as stream:
            self.values = dict(line.rstrip("\n").split("\t") for line in stream)

    def __iter__(self) -> Iterator[Coord]:
        return (Coord(sample=sample) for sample in self.values)

    def __getitem__(self, coord: Coord) -> int:
        return int(self.values[coord.sample])

    @classmethod
    def write(cls, chunks: Iterable[tuple[Coord, int]]) -> SampleValuesDirectory:
        result = SampleValuesDirectory()
        with (Path(result.path) / "samples.tsv").open("w") as stream:
            for coord, value in chunks:
                stream.write(f"{coord.sample}\t{value}\n")
        return result


def square_samples(
    samples: Annotated[int, ForEach["sample"]],
    delay_seconds: int = 3,
) -> Annotated[int, ForEach["sample"]]:
    time.sleep(delay_seconds * min(abs(samples), 3))
    return samples * samples


def add_one(
    squares: Annotated[int, ForEach["sample"]],
    delay_seconds: int = 3,
) -> Annotated[int, ForEach["sample"]]:
    time.sleep(delay_seconds)
    return squares + 1


def sum_samples(
    samples: SampleValuesFormat,
    start: int = 0,
    more_samples: SampleValuesFormat = None,
) -> SampleValuesFormat:
    result = SampleValuesFormat()
    total = start
    for values in (samples, more_samples):
        if values is not None:
            with values.open() as stream:
                total += sum(int(line.rstrip("\n").split("\t")[1]) for line in stream)
    with result.open() as stream:
        stream.write(f"total\t{total}\n")
    return result


plugin = Plugin(
    name="adagio-cell-demo",
    version="0.1.0",
    package="adagio_cell_demo",
    website="https://github.com/cymis/adagio-cli",
    description="Sample-wise arithmetic for testing cell progress.",
)
plugin.register_semantic_types(CounterSamples)
plugin.register_formats(SampleValuesFormat, SampleValuesDirectory)
plugin.register_artifact_class(
    CounterSamples,
    directory_format=SampleValuesDirectory,
    axes={ForEach["sample"]: SampleAxis},
)
plugin.methods.register_function(
    function=square_samples,
    inputs={"samples": CounterSamples},
    parameters={"delay_seconds": Int % Range(0, 10, inclusive_end=True)},
    outputs=[("squares", CounterSamples)],
    name="Square samples",
    description="Square each sample value independently.",
    input_descriptions={"samples": "One integer per named sample."},
    parameter_descriptions={
        "delay_seconds": "Demo delay per unit of input magnitude, capped at three units."
    },
    output_descriptions={"squares": "Squared values with the original sample IDs."},
)
plugin.methods.register_function(
    function=add_one,
    inputs={"squares": CounterSamples},
    parameters={"delay_seconds": Int % Range(0, 10, inclusive_end=True)},
    outputs=[("incremented", CounterSamples)],
    name="Add one",
    description="Add one to each square as its sample becomes available.",
    input_descriptions={"squares": "Squared sample values."},
    parameter_descriptions={
        "delay_seconds": "Time spent processing each square in the demo."
    },
    output_descriptions={
        "incremented": "The squared values plus one, keyed by sample."
    },
)
plugin.methods.register_function(
    function=sum_samples,
    inputs={"samples": CounterSamples, "more_samples": CounterSamples},
    parameters={"start": Int},
    outputs=[("total", CounterSamples)],
    name="Sum samples",
    description="Add every sample value into one total. Runs once on the whole artifact.",
    input_descriptions={
        "samples": "One integer per named sample.",
        "more_samples": "A second set of values to include in the total.",
    },
    parameter_descriptions={"start": "The number the total starts from."},
    output_descriptions={"total": "One row named total."},
)
