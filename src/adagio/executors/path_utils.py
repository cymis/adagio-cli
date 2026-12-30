import os
from pathlib import Path
from typing import Iterable

from adagio.model.arguments import AdagioArguments
from adagio.model.pipeline import AdagioSignature

from .container_support import collection_member_path, is_uri

InputSource = str | list[str] | dict[str, str]


def resolve_host_path(*, source: str, cwd: Path) -> str:
    if is_uri(source):
        return source
    path = Path(source)
    if path.is_absolute():
        return str(path.resolve())
    return str((cwd / path).resolve())


def resolve_host_input(*, source: InputSource, cwd: Path) -> InputSource:
    if isinstance(source, list):
        return [resolve_host_path(source=item, cwd=cwd) for item in source]
    if isinstance(source, dict):
        return {
            key: resolve_host_path(source=value, cwd=cwd)
            for key, value in source.items()
        }
    return resolve_host_path(source=source, cwd=cwd)


def resolve_output_destination(
    *,
    output_name: str,
    output_names: Iterable[str],
    outputs: str | dict[str, str],
    suffix: str,
) -> str:
    """Resolve the complete filename using the result's save suffix."""
    if isinstance(outputs, str):
        return append_output_suffix(os.path.join(outputs, output_name), suffix)

    if isinstance(outputs, dict):
        raw_dest = outputs.get(output_name)
        if raw_dest is None:
            expected_outputs = ", ".join(sorted(output_names))
            provided_outputs = ", ".join(sorted(outputs.keys())) or "<none>"
            raise KeyError(
                "Missing destination for output "
                f"{output_name!r}. Expected output names: [{expected_outputs}]. "
                f"Provided output names: [{provided_outputs}]."
            )
        if is_directory_path(raw_dest):
            return append_output_suffix(os.path.join(raw_dest, output_name), suffix)
        return append_output_suffix(raw_dest, suffix)

    raise TypeError("Unsupported outputs configuration.")


def is_directory_path(destination: str) -> bool:
    """Whether an output destination names a directory: it ends in a separator.

    Only the text decides, never the disk, so a pipeline file shared to another
    machine means the same thing there.
    """
    return destination.endswith(("/", os.sep))


def append_output_suffix(destination: str, suffix: str) -> str:
    if suffix and not destination.endswith(suffix):
        return destination + suffix
    return destination


def planned_output_paths(
    signature: AdagioSignature, arguments: AdagioArguments, output_ids: set[str] | None
) -> list[tuple[str, Path, bool]]:
    """Resolve local outputs in the execution plan, using their declared Rachis type."""
    paths = []
    names = [output.name for output in signature.outputs]
    for output in signature.outputs:
        if output_ids is not None and output.id not in output_ids:
            continue
        collection = output.type.startswith(("Collection[", "List["))
        suffix = ".qzv" if output.type == "Visualization" else ".qza"
        for configured in (arguments.outputs, arguments.publish):
            if isinstance(configured, dict) and output.name not in configured:
                continue
            path = resolve_output_destination(
                output_name=output.name,
                output_names=names,
                outputs=configured,
                suffix="" if collection else suffix,
            )
            if not is_uri(path):
                paths.append((output.name, Path(path), collection))
    return paths


def check_output_overlaps(paths: list[tuple[str, Path, bool]]) -> None:
    if not any(collection for _, _, collection in paths):
        return
    resolved = [(name, path.resolve(), collection) for name, path, collection in paths]
    for name, folder, collection in resolved:
        if not collection:
            continue
        for other_name, path, _ in resolved:
            if folder == path and name == other_name:
                continue  # Identical save and publish paths share a copy.
            if folder == path or folder in path.parents or path in folder.parents:
                raise ValueError(
                    f"Collection paths overlap: {name} at {folder} and {other_name} at {path}"
                )


def check_collection_destination(path: Path) -> None:
    """Only a folder holding an earlier saved collection and nothing else may be replaced."""
    if path.is_symlink() or (path.exists() and not (path / ".order").is_file()):
        raise FileExistsError(f"Collection destination already exists: {path}")
    if not path.exists():
        return
    # Replacing removes the whole folder, so everything in it must be the
    # collection's own. Finder adds .DS_Store to a folder a person has opened.
    keys = (path / ".order").read_text(encoding="utf-8").splitlines()
    own = {
        path / ".order",
        path / ".DS_Store",
        *(collection_member_path(path, key) for key in keys),
    }
    extra = sorted(entry.name for entry in path.iterdir() if entry not in own)
    if extra:
        raise FileExistsError(
            f"Collection destination holds other files or folders: {path} "
            f"({', '.join(extra)})"
        )
