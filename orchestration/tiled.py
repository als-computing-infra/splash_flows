"""Register data files and Zarr/HDF5 stores to the Tiled catalog.

Intended to run on a Ride worker. The file path must be accessible
to the Tiled server's filesystem.
"""
from dotenv import load_dotenv
import os
from pathlib import Path

from prefect import flow, get_run_logger, task
from tiled.client import from_uri


load_dotenv()


@task(name="register-file-to-tiled", task_run_name="register-{path}")
def register_file_to_tiled(
    path: Path | str,
    prefix: str | None = None,
    overwrite: bool = False,
    tags: list[str] | None = None,
) -> None:
    logger = get_run_logger()
    path = Path(path)
    tiled_uri = os.environ["TILED_URI"]
    node = from_uri(tiled_uri)
    for segment in (prefix or "").strip("/").split("/"):
        if segment:
            node = node[segment]

    key = path.name  # keeps "rec<name>" and "rec<name>.zarr" distinct
    if key in node:
        if overwrite:
            node[key].delete(recursive=True, external_only=True)
        else:
            entry = node[key]
            merged = sorted(set(entry.access_tags) | set(tags or []))
            if merged != sorted(entry.access_tags):
                entry.update_metadata(access_tags=merged)
            logger.info(f"{key} already registered under {prefix!r}; tags={merged}")
            return

    if path.is_dir() and not path.suffix:
        files = sorted(p for p in path.iterdir() if p.suffix.lower() in (".tif", ".tiff"))
        node.register(*files, key=key, access_tags=tags)
    else:
        node.register(path, key=key, access_tags=tags)
    logger.info(f"Registered {path} under {prefix!r} as {key!r} with tags {tags}")


@task(name="check-tiled-tags", task_run_name="check-tags-{path}")
def check_tags(
    path: Path | str,
    prefix: str,
    expected_tags: set[str],
) -> tuple[bool, list[str]]:
    """Check whether a registered dataset has the expected tags applied.

    Navigates to the entry corresponding to ``path`` under ``prefix`` in the
    Tiled catalog and compares its ``access_tags`` against ``expected_tags``.

    Entries are keyed by the full file or directory name, matching
    ``register_file_to_tiled``.

    Args:
        path: Path to the file or store that was registered.
        prefix: Sub-path within the Tiled catalog where the entry was registered.
        expected_tags: Tags that must be present on the entry.

    Returns:
        A tuple ``(ok, actual_tags)`` where ``ok`` is True iff every tag in
        ``expected_tags`` is present in the entry's ``access_tags``.

    Raises:
        KeyError: If the entry cannot be located under ``prefix``.
    """
    logger = get_run_logger()
    path = Path(path)
    tiled_uri = os.environ["TILED_URI"]
    client = from_uri(tiled_uri)

    # Navigate to the prefix node
    node = client
    for segment in prefix.strip("/").split("/"):
        if segment:
            node = node[segment]

    # Entries are keyed by the full file or directory name (see register_file_to_tiled).
    node = node[path.name]

    actual = list(node.access_tags)

    ok = expected_tags <= set(actual)
    logger.info(
        f"{path.name} under {prefix!r}: "
        f"expected={sorted(expected_tags)} actual={actual} ok={ok}"
    )
    return ok, actual


@flow(name="register-to-tiled", flow_run_name="register-{path}")
def register_to_tiled(
    path: Path | str,
    prefix: str | None = None,
    overwrite: bool = False,
    tags: list[str] | None = None,
) -> None:
    """Register a file or Zarr store to the Tiled server.

    Args:
        path: Path to the file or Zarr store (client filesystem).
        prefix: Optional sub-path within the Tiled catalog.
        overwrite: Whether to overwrite existing entries in the Tiled catalog.
        tags: Optional list of tags to apply to the registered entry.
    """
    logger = get_run_logger()
    path = Path(path)
    logger.info(f"Submitting task: register {path} to Tiled (prefix={prefix!r})")
    register_file_to_tiled(path, prefix=prefix, overwrite=overwrite, tags=tags)


if __name__ == "__main__":
    h5 = Path(os.environ["EXAMPLE_H5_PATH"])
    tiffs = Path(os.environ["EXAMPLE_TIFFS_PATH"])
    zarr = Path(os.environ["EXAMPLE_ZARR_PATH"])

    cases = [
        (h5,    "beamlines/bl832/raw/",     {"bl832"}),
        (tiffs, "beamlines/bl832/scratch",  {"bl832", "dabramov"}),
        (zarr,  "beamlines/bl832/scratch",  {"bl832"}),
    ]

    for path, prefix, tags in cases:
        register_to_tiled(path=path, prefix=prefix, tags=list(tags), overwrite=False)

    for path, prefix, expected in cases:
        ok, actual = check_tags(path, prefix, expected)
        print(f"{'✓' if ok else '✗'} {path.name}: expected={sorted(expected)} actual={actual}")
