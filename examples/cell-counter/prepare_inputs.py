"""Prepare the sample artifact, plugin catalog and CLI environment configuration."""

import argparse
import json
import sys
from pathlib import Path

from adagio_cell_demo import SampleValuesFormat
from rachis import Artifact

from adagio.qapi import generate_qapi_payload


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    args.directory.mkdir(parents=True, exist_ok=True)
    artifact = args.directory / "samples.qza"
    if not artifact.exists():
        samples = Path(__file__).with_name("samples.tsv")
        Artifact.import_data(
            "CounterSamples", str(samples), view_type=SampleValuesFormat
        ).save(str(artifact))

    catalog = generate_qapi_payload(plugins=["adagio-cell-demo"])
    (args.directory / "qapi.json").write_text(json.dumps(catalog, indent=2) + "\n")
    environment = {"kind": "conda", "prefix": sys.prefix}
    config = {"version": 1, "plugins": {"adagio_cell_demo": environment}}
    (args.directory / "config.json").write_text(json.dumps(config, indent=2) + "\n")


if __name__ == "__main__":
    main()
