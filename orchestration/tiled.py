"""Register data files and Zarr/HDF5 stores to the Tiled catalog.

Intended to run on a Ride worker. The file path must be accessible
to the Tiled server's filesystem.
"""
from dotenv import load_dotenv
import logging
import os
from pathlib import Path
from typing import Any

from prefect import flow, get_run_logger, task
from tiled.client import from_uri
from tiled.client.utils import ClientError


load_dotenv()

# Start of the detail message the Tiled server sends, with status 403, when it
# refuses a request because of its access tags (unknown tag, or not an owner).
_TAG_REJECTION_DETAIL = "Access policy rejects the provided access tags"


def _is_tag_rejection(error: ClientError) -> bool:
    """Return True if Tiled refused a request because of its access tags.

    Other failures (missing scopes, missing entries, server errors) return False.
    """
    return error.response.status_code == 403 and _TAG_REJECTION_DETAIL in error.response.text


def _add_tags_one_at_a_time(
    entry: Any,
    current_tags: list[str],
    optional_tags: list[str],
    logger: logging.Logger | logging.LoggerAdapter,
) -> list[str]:
    """Add tags to a Tiled entry one at a time, skipping any the server rejects.

    Tiled rejects a whole list of tags if a single one is unknown, and its error
    names only one of them, so each tag is tried on its own.

    Args:
        entry: The Tiled entry to tag.
        current_tags: Tags already applied to the entry.
        optional_tags: Tags to add if the server accepts them.
        logger: Logger for reporting skipped tags.

    Returns:
        The tags applied to the entry afterwards.

    Raises:
        ClientError: If an update fails for a reason other than a rejected tag.
    """
    applied = list(current_tags)
    for tag in optional_tags:
        if tag in applied:
            continue
        try:
            entry.update_metadata(access_tags=sorted({*applied, tag}))
        except ClientError as e:
            if not _is_tag_rejection(e):
                raise
            logger.warning(f"Tiled rejected access tag {tag!r}; leaving it off. Server said: {e.response.text}")
            continue
        applied.append(tag)
    return applied


@task(name="register-file-to-tiled", task_run_name="register-{path}")
def register_file_to_tiled(
    path: Path | str,
    prefix: str | None = None,
    overwrite: bool = False,
    tags: list[str] | None = None,
    optional_tags: list[str] | None = None,
) -> None:
    """Register a file, TIFF directory or Zarr/HDF5 store to the Tiled catalog.

    The entry is keyed by the full file or directory name. If it is already
    registered and ``overwrite`` is False, only its tags are updated.

    Args:
        path: Path to the file or store, as seen by the Tiled server's filesystem.
        prefix: Sub-path within the Tiled catalog to register under. It must already exist.
        overwrite: Whether to delete and re-register an existing entry with the same key.
        tags: Access tags the entry must have. The task fails if Tiled rejects any of them.
        optional_tags: Access tags to apply if Tiled accepts them. Any it rejects,
            for example a tag not yet defined on the server, is left off with a warning.

    Raises:
        KeyError: If ``prefix`` does not exist in the catalog.
        ClientError: If Tiled refuses the registration or one of ``tags``.
    """
    logger = get_run_logger()
    path = Path(path)
    tiled_uri = os.environ["TILED_URI"]
    node = from_uri(tiled_uri)
    for segment in (prefix or "").strip("/").split("/"):
        if segment:
            node = node[segment]

    required = list(tags or [])
    optional = [tag for tag in (optional_tags or []) if tag not in required]

    key = path.name  # keeps "rec<name>" and "rec<name>.zarr" distinct
    if key in node:
        if overwrite:
            node[key].delete(recursive=True, external_only=True)
        else:
            entry = node[key]
            existing = sorted(entry.access_tags)
            with_required = sorted({*existing, *required})
            wanted = sorted({*with_required, *optional})
            applied = existing
            if wanted != existing:
                try:
                    entry.update_metadata(access_tags=wanted)
                    applied = wanted
                except ClientError as e:
                    if not (optional and _is_tag_rejection(e)):
                        raise
                    logger.warning(f"Tiled rejected tags {wanted} for {key}; adding optional tags one at a time.")
                    if with_required != existing:
                        entry.update_metadata(access_tags=with_required)
                    applied = _add_tags_one_at_a_time(entry, with_required, optional, logger)
            logger.info(f"{key} already registered under {prefix!r}; tags={sorted(applied)}")
            return

    if path.is_dir() and not path.suffix:
        uris = sorted(p for p in path.iterdir() if p.suffix.lower() in (".tif", ".tiff"))
    else:
        uris = [path]

    try:
        node.register(*uris, key=key, access_tags=(required + optional) or None)
        applied = required + optional
    except ClientError as e:
        if not (optional and _is_tag_rejection(e)):
            raise
        logger.warning(
            f"Tiled rejected tags {required + optional} for {key}; "
            f"registering with {required} and adding optional tags one at a time."
        )
        entry = node.register(*uris, key=key, access_tags=required or None)
        applied = _add_tags_one_at_a_time(entry, required, optional, logger)
    logger.info(f"Registered {path} under {prefix!r} as {key!r} with tags {applied}")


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
    optional_tags: list[str] | None = None,
) -> None:
    """Register a file or Zarr store to the Tiled server.

    Args:
        path: Path to the file or Zarr store (client filesystem).
        prefix: Optional sub-path within the Tiled catalog.
        overwrite: Whether to overwrite existing entries in the Tiled catalog.
        tags: Optional list of tags the registered entry must have.
        optional_tags: Optional list of tags to apply only if Tiled accepts them.
    """
    logger = get_run_logger()
    path = Path(path)
    logger.info(f"Submitting task: register {path} to Tiled (prefix={prefix!r})")
    register_file_to_tiled(path, prefix=prefix, overwrite=overwrite, tags=tags, optional_tags=optional_tags)


if __name__ == "__main__":
    h5 = Path(os.environ["EXAMPLE_H5_PATH"])
    tiffs = Path(os.environ["EXAMPLE_TIFFS_PATH"])
    zarr = Path(os.environ["EXAMPLE_ZARR_PATH"])

    cases = [
        (h5,    "beamlines/bl832/raw/",       {"bl832"}),
        (tiffs, "beamlines/bl832/processed",  {"bl832", "dabramov"}),
        (zarr,  "beamlines/bl832/processed",  {"bl832"}),
    ]

    for path, prefix, tags in cases:
        register_to_tiled(path=path, prefix=prefix, tags=list(tags), overwrite=False)

    for path, prefix, expected in cases:
        ok, actual = check_tags(path, prefix, expected)
        print(f"{'✓' if ok else '✗'} {path.name}: expected={sorted(expected)} actual={actual}")
