"""Unit tests for ``orchestration.tiled``.

Tests run inside a Prefect ephemeral server (``prefect_test_harness``) so the
real task engine is exercised, but Tiled itself is mocked — no real Tiled
server, no network calls.

Coverage:
  - ``register_file_to_tiled``: h5, zarr and TIFF-directory registration with
    access tags, ``str`` path coercion, existing entries (tag merge, no-op,
    overwrite), failure propagation, missing prefix.
  - ``register_file_to_tiled`` optional tags: all accepted, some or all rejected
    by the server and left off, required tag rejected, non-tag errors, existing
    entries.
  - ``check_tags``: tags present, tag missing, TIFF directory keyed by name,
    no tags, missing entry raises ``KeyError``.
  - ``register_to_tiled`` flow: delegates with the right args, coerces ``str``.
"""
import warnings

from prefect.testing.utilities import prefect_test_harness
import pytest
from pytest_mock import MockFixture
from tiled.client import utils as tiled_client_utils
from tiled.client.utils import ClientError

from orchestration.tiled import (
    check_tags,
    register_file_to_tiled,
    register_to_tiled,
)

warnings.filterwarnings("ignore", category=DeprecationWarning)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture(autouse=True, scope="session")
def prefect_test_fixture():
    """Provide an ephemeral Prefect server for the whole test session."""
    with prefect_test_harness():
        yield


@pytest.fixture(autouse=True)
def _tiled_uri_env(monkeypatch):
    """Set ``TILED_URI`` so ``os.environ[...]`` reads in the module don't error."""
    monkeypatch.setenv("TILED_URI", "http://tiled.test")


# ---------------------------------------------------------------------------
# Mock Tiled node
# ---------------------------------------------------------------------------

class MockNode:
    """Stand-in for a Tiled node.

    Strict by design: ``node[missing_key]`` raises ``KeyError`` to match real
    Tiled behavior, so tests for the missing-entry warning path actually work.
    Build prefix chains explicitly with ``add_child`` or the
    ``build_prefix_chain`` helper below.

    Pass ``defined_tags`` to make the node behave like a server with a
    tag-based access policy: registering or updating with any tag outside that
    set raises the same 403 ``ClientError`` Tiled does, and changes nothing.
    Only accepted calls are recorded in ``register_calls``/``update_calls``.
    """

    def __init__(self, access_tags=None, uri="http://tiled.test/node", defined_tags=None):
        self.access_tags = list(access_tags or [])
        self.uri = uri
        self.defined_tags = defined_tags
        self._children: dict[str, "MockNode"] = {}
        self.register_calls: list[dict] = []
        self.update_calls: list[dict] = []
        self.delete_calls: list[dict] = []

    def add_child(self, key: str, node: "MockNode") -> "MockNode":
        self._children[key] = node
        node._parent, node._key = self, key
        return node

    def __getitem__(self, key):
        return self._children[key]

    def __iter__(self):
        return iter(self._children)

    def __contains__(self, key):
        return key in self._children

    def _reject_undefined_tags(self, access_tags):
        if self.defined_tags is None:
            return
        for tag in sorted(access_tags or []):
            if tag not in self.defined_tags:
                raise tag_rejection_error(tag)

    def register(self, *uris, key=None, access_tags=None):
        self._reject_undefined_tags(access_tags)
        self.register_calls.append({"uris": uris, "key": key, "access_tags": access_tags})
        return self.add_child(key, MockNode(access_tags=access_tags, defined_tags=self.defined_tags))

    def update_metadata(self, access_tags=None):
        self._reject_undefined_tags(access_tags)
        self.update_calls.append({"access_tags": access_tags})
        self.access_tags = list(access_tags)

    def delete(self, **kwargs):
        self.delete_calls.append(kwargs)
        del self._parent._children[self._key]


def tiled_client_error(status_code: int, detail: str) -> ClientError:
    """Build the error the Tiled client raises for a failed request."""
    httpx = tiled_client_utils.httpx  # the HTTP library Tiled's client errors are built on
    request = httpx.Request("POST", "http://tiled.test/api/v1/register/")
    response = httpx.Response(status_code, json={"detail": detail}, request=request)
    return ClientError(f"{status_code}: {detail} {request.url}", request, response)


def tag_rejection_error(tag: str) -> ClientError:
    """The 403 that Tiled 0.2.24 answers with when an access tag is not defined on the server."""
    return tiled_client_error(
        403,
        "Access policy rejects the provided access tags.\n"
        f"Cannot apply tag to node: tag={tag!r} is not defined",
    )


def build_prefix_chain(segments: list[str], leaf: MockNode) -> MockNode:
    """Build ``client[seg1][seg2]...[segN] -> leaf`` and return the root.

    Used to mirror the prefix-navigation loop in ``register_file_to_tiled``
    and ``check_tags`` (``for segment in prefix.strip("/").split("/")``).
    """
    current = leaf
    for segment in reversed(segments):
        parent = MockNode()
        parent.add_child(segment, current)
        current = parent
    return current


# ---------------------------------------------------------------------------
# register_file_to_tiled — happy paths
# ---------------------------------------------------------------------------

def test_register_h5_registers_with_tags(mocker: MockFixture, tmp_path):
    """An .h5 file is registered once, keyed by its full name, with its tags."""
    h5 = tmp_path / "scan.h5"
    h5.touch()

    prefix_node = MockNode()
    client = build_prefix_chain(["beamlines", "bl832", "raw"], prefix_node)
    mocker.patch("orchestration.tiled.from_uri", return_value=client)

    register_file_to_tiled(
        path=h5,
        prefix="beamlines/bl832/raw",
        tags=["raw", "bl832"],
    )

    assert prefix_node.register_calls == [
        {"uris": (h5,), "key": "scan.h5", "access_tags": ["raw", "bl832"]}
    ]
    assert prefix_node.update_calls == []


def test_register_zarr_registers_with_tags(mocker: MockFixture, tmp_path):
    """A .zarr store is registered as a single entry keyed by its full name."""
    zarr = tmp_path / "sample.zarr"
    zarr.mkdir()

    prefix_node = MockNode()
    client = build_prefix_chain(["beamlines", "bl832", "processed"], prefix_node)
    mocker.patch("orchestration.tiled.from_uri", return_value=client)

    register_file_to_tiled(
        path=zarr,
        prefix="beamlines/bl832/processed",
        tags=["bl832"],
    )

    assert prefix_node.register_calls == [
        {"uris": (zarr,), "key": "sample.zarr", "access_tags": ["bl832"]}
    ]


def test_register_no_tags_passes_none(mocker: MockFixture, tmp_path):
    """With no tags and no prefix, the file is registered at the root with ``access_tags=None``."""
    h5 = tmp_path / "scan.h5"
    h5.touch()

    root = MockNode()
    mocker.patch("orchestration.tiled.from_uri", return_value=root)

    register_file_to_tiled(path=h5)

    assert root.register_calls == [
        {"uris": (h5,), "key": "scan.h5", "access_tags": None}
    ]


def test_register_string_path_is_coerced(mocker: MockFixture, tmp_path):
    """Passing ``path`` as a ``str`` must be coerced to ``Path``.

    Regression test: without ``Path(path)``, the ``path.name`` and
    ``path.is_dir()`` calls explode with ``AttributeError``.
    """
    h5 = tmp_path / "scan.h5"
    h5.touch()

    prefix_node = MockNode()
    client = build_prefix_chain(["beamlines", "bl832", "raw"], prefix_node)
    mocker.patch("orchestration.tiled.from_uri", return_value=client)

    register_file_to_tiled(
        path=str(h5),
        prefix="beamlines/bl832/raw",
        tags=["raw"],
    )

    assert prefix_node.register_calls == [
        {"uris": (h5,), "key": "scan.h5", "access_tags": ["raw"]}
    ]


def test_register_tiff_dir_registers_one_stack(mocker: MockFixture, tmp_path):
    """A directory with no suffix is registered as one entry made of its sorted TIFFs."""
    tiff_dir = tmp_path / "tiffs"
    tiff_dir.mkdir()
    (tiff_dir / "frame_0001.tiff").touch()
    (tiff_dir / "frame_0000.tif").touch()
    (tiff_dir / "notes.txt").touch()  # non-TIFF files are left out

    prefix_node = MockNode()
    client = build_prefix_chain(["beamlines", "bl832", "processed"], prefix_node)
    mocker.patch("orchestration.tiled.from_uri", return_value=client)

    register_file_to_tiled(
        path=tiff_dir,
        prefix="beamlines/bl832/processed",
        tags=["bl832"],
    )

    assert prefix_node.register_calls == [
        {
            "uris": (tiff_dir / "frame_0000.tif", tiff_dir / "frame_0001.tiff"),
            "key": "tiffs",
            "access_tags": ["bl832"],
        }
    ]


def test_register_tiff_dir_and_zarr_get_distinct_keys(mocker: MockFixture, tmp_path):
    """``rec_x/`` and ``rec_x.zarr`` under the same prefix must not collide."""
    tiff_dir = tmp_path / "rec_x"
    tiff_dir.mkdir()
    (tiff_dir / "rec_x_0000.tiff").touch()
    zarr = tmp_path / "rec_x.zarr"
    zarr.mkdir()

    prefix_node = MockNode()
    client = build_prefix_chain(["beamlines", "bl832", "processed"], prefix_node)
    mocker.patch("orchestration.tiled.from_uri", return_value=client)

    register_file_to_tiled(path=tiff_dir, prefix="beamlines/bl832/processed", tags=["bl832"])
    register_file_to_tiled(path=zarr, prefix="beamlines/bl832/processed", tags=["bl832"])

    assert [call["key"] for call in prefix_node.register_calls] == ["rec_x", "rec_x.zarr"]
    assert sorted(prefix_node) == ["rec_x", "rec_x.zarr"]


# ---------------------------------------------------------------------------
# register_file_to_tiled — entry already registered
# ---------------------------------------------------------------------------

def test_register_existing_entry_merges_new_tags(mocker: MockFixture, tmp_path):
    """An existing entry is not re-registered; missing tags are merged onto it."""
    h5 = tmp_path / "scan.h5"
    h5.touch()

    entry_node = MockNode(access_tags=["raw"])
    prefix_node = MockNode()
    prefix_node.add_child("scan.h5", entry_node)
    client = build_prefix_chain(["beamlines", "bl832", "raw"], prefix_node)
    mocker.patch("orchestration.tiled.from_uri", return_value=client)

    register_file_to_tiled(
        path=h5,
        prefix="beamlines/bl832/raw",
        tags=["bl832", "raw"],
    )

    assert prefix_node.register_calls == []
    assert entry_node.update_calls == [{"access_tags": ["bl832", "raw"]}]
    assert entry_node.delete_calls == []


def test_register_existing_entry_with_same_tags_is_a_no_op(mocker: MockFixture, tmp_path):
    """Re-running with tags the entry already has changes nothing."""
    h5 = tmp_path / "scan.h5"
    h5.touch()

    entry_node = MockNode(access_tags=["raw", "bl832"])
    prefix_node = MockNode()
    prefix_node.add_child("scan.h5", entry_node)
    client = build_prefix_chain(["beamlines", "bl832", "raw"], prefix_node)
    mocker.patch("orchestration.tiled.from_uri", return_value=client)

    register_file_to_tiled(
        path=h5,
        prefix="beamlines/bl832/raw",
        tags=["bl832", "raw"],
    )

    assert prefix_node.register_calls == []
    assert entry_node.update_calls == []
    assert entry_node.delete_calls == []
    assert "scan.h5" in prefix_node


def test_register_overwrite_deletes_then_registers(mocker: MockFixture, tmp_path):
    """``overwrite=True`` removes the existing catalog entry and registers afresh."""
    h5 = tmp_path / "scan.h5"
    h5.touch()

    old_entry = MockNode(access_tags=["old"])
    prefix_node = MockNode()
    prefix_node.add_child("scan.h5", old_entry)
    client = build_prefix_chain(["beamlines", "bl832", "raw"], prefix_node)
    mocker.patch("orchestration.tiled.from_uri", return_value=client)

    register_file_to_tiled(
        path=h5,
        prefix="beamlines/bl832/raw",
        overwrite=True,
        tags=["raw"],
    )

    assert old_entry.delete_calls == [{"recursive": True, "external_only": True}]
    assert prefix_node.register_calls == [
        {"uris": (h5,), "key": "scan.h5", "access_tags": ["raw"]}
    ]
    assert prefix_node["scan.h5"] is not old_entry
    assert prefix_node["scan.h5"].access_tags == ["raw"]


# ---------------------------------------------------------------------------
# register_file_to_tiled — failures
# ---------------------------------------------------------------------------

def test_register_failure_propagates(mocker: MockFixture, tmp_path):
    """A rejected registration (e.g. an undefined tag) is raised, not swallowed."""
    h5 = tmp_path / "scan.h5"
    h5.touch()

    prefix_node = MockNode()
    client = build_prefix_chain(["beamlines", "bl832", "raw"], prefix_node)
    mocker.patch("orchestration.tiled.from_uri", return_value=client)
    mocker.patch.object(prefix_node, "register", side_effect=tag_rejection_error("nope"))

    with pytest.raises(ClientError, match="is not defined"):
        register_file_to_tiled(
            path=h5,
            prefix="beamlines/bl832/raw",
            tags=["nope"],
        )


def test_register_missing_prefix_raises_key_error(mocker: MockFixture, tmp_path):
    """The prefix containers must already exist; a missing one raises ``KeyError``."""
    h5 = tmp_path / "scan.h5"
    h5.touch()

    client = build_prefix_chain(["beamlines"], MockNode())
    mocker.patch("orchestration.tiled.from_uri", return_value=client)

    with pytest.raises(KeyError):
        register_file_to_tiled(path=h5, prefix="beamlines/bl832/raw", tags=["raw"])


# ---------------------------------------------------------------------------
# register_file_to_tiled — optional tags
# ---------------------------------------------------------------------------

def test_register_optional_tags_all_accepted_registers_once(mocker: MockFixture, tmp_path):
    """When Tiled accepts every tag, required and optional tags go in one registration."""
    zarr = tmp_path / "sample.zarr"
    zarr.mkdir()

    prefix_node = MockNode(defined_tags={"8.3.2-staff", "bl832", "BLS-00761"})
    client = build_prefix_chain(["beamlines", "bl832", "processed"], prefix_node)
    mocker.patch("orchestration.tiled.from_uri", return_value=client)

    register_file_to_tiled(
        path=zarr,
        prefix="beamlines/bl832/processed",
        tags=["8.3.2-staff"],
        optional_tags=["bl832", "BLS-00761"],
    )

    assert prefix_node.register_calls == [
        {"uris": (zarr,), "key": "sample.zarr", "access_tags": ["8.3.2-staff", "bl832", "BLS-00761"]}
    ]
    assert prefix_node["sample.zarr"].update_calls == []


@pytest.mark.parametrize(
    "defined_tags,expected_tags",
    [
        ({"8.3.2-staff", "BLS-00761"}, ["8.3.2-staff", "BLS-00761"]),  # "bl832" not defined
        ({"8.3.2-staff", "bl832"}, ["8.3.2-staff", "bl832"]),          # proposal not defined
        ({"8.3.2-staff"}, ["8.3.2-staff"]),                            # neither defined
    ],
)
def test_register_leaves_off_optional_tags_tiled_rejects(
    mocker: MockFixture, tmp_path, defined_tags, expected_tags
):
    """Optional tags the server does not define are left off; the entry keeps the rest."""
    zarr = tmp_path / "sample.zarr"
    zarr.mkdir()

    prefix_node = MockNode(defined_tags=defined_tags)
    client = build_prefix_chain(["beamlines", "bl832", "processed"], prefix_node)
    mocker.patch("orchestration.tiled.from_uri", return_value=client)

    register_file_to_tiled(
        path=zarr,
        prefix="beamlines/bl832/processed",
        tags=["8.3.2-staff"],
        optional_tags=["bl832", "BLS-00761"],
    )

    # The combined list was rejected, so the entry was registered with the required tag alone.
    assert prefix_node.register_calls == [
        {"uris": (zarr,), "key": "sample.zarr", "access_tags": ["8.3.2-staff"]}
    ]
    assert sorted(prefix_node["sample.zarr"].access_tags) == sorted(expected_tags)


def test_register_required_tag_rejected_raises(mocker: MockFixture, tmp_path):
    """A required tag the server rejects fails the task and registers nothing."""
    zarr = tmp_path / "sample.zarr"
    zarr.mkdir()

    prefix_node = MockNode(defined_tags={"bl832"})
    client = build_prefix_chain(["beamlines", "bl832", "processed"], prefix_node)
    mocker.patch("orchestration.tiled.from_uri", return_value=client)

    with pytest.raises(ClientError, match="tag='8.3.2-staff' is not defined"):
        register_file_to_tiled(
            path=zarr,
            prefix="beamlines/bl832/processed",
            tags=["8.3.2-staff"],
            optional_tags=["bl832"],
        )

    assert "sample.zarr" not in prefix_node


def test_register_non_tag_error_is_not_retried(mocker: MockFixture, tmp_path):
    """Errors that are not tag rejections (e.g. missing scopes) are raised straight away."""
    zarr = tmp_path / "sample.zarr"
    zarr.mkdir()

    prefix_node = MockNode()
    client = build_prefix_chain(["beamlines", "bl832", "processed"], prefix_node)
    mocker.patch("orchestration.tiled.from_uri", return_value=client)
    mock_register = mocker.patch.object(
        prefix_node,
        "register",
        side_effect=tiled_client_error(401, "Not enough permissions. Requires scopes ['register']."),
    )

    with pytest.raises(ClientError, match="Not enough permissions"):
        register_file_to_tiled(
            path=zarr,
            prefix="beamlines/bl832/processed",
            tags=["8.3.2-staff"],
            optional_tags=["bl832"],
        )

    mock_register.assert_called_once()


def test_register_existing_entry_adds_only_accepted_optional_tags(mocker: MockFixture, tmp_path):
    """On an existing entry, accepted optional tags are merged and rejected ones left off."""
    zarr = tmp_path / "sample.zarr"
    zarr.mkdir()

    defined_tags = {"8.3.2-staff", "BLS-00761"}
    entry_node = MockNode(access_tags=["8.3.2-staff"], defined_tags=defined_tags)
    prefix_node = MockNode(defined_tags=defined_tags)
    prefix_node.add_child("sample.zarr", entry_node)
    client = build_prefix_chain(["beamlines", "bl832", "processed"], prefix_node)
    mocker.patch("orchestration.tiled.from_uri", return_value=client)

    register_file_to_tiled(
        path=zarr,
        prefix="beamlines/bl832/processed",
        tags=["8.3.2-staff"],
        optional_tags=["bl832", "BLS-00761"],
    )

    assert prefix_node.register_calls == []
    assert entry_node.update_calls == [{"access_tags": ["8.3.2-staff", "BLS-00761"]}]
    assert entry_node.delete_calls == []


def test_register_existing_entry_missing_required_tag_gets_it_despite_rejections(
    mocker: MockFixture, tmp_path
):
    """An existing entry still receives the required tag when an optional tag is rejected."""
    zarr = tmp_path / "sample.zarr"
    zarr.mkdir()

    defined_tags = {"8.3.2-staff", "old"}
    entry_node = MockNode(access_tags=["old"], defined_tags=defined_tags)
    prefix_node = MockNode(defined_tags=defined_tags)
    prefix_node.add_child("sample.zarr", entry_node)
    client = build_prefix_chain(["beamlines", "bl832", "processed"], prefix_node)
    mocker.patch("orchestration.tiled.from_uri", return_value=client)

    register_file_to_tiled(
        path=zarr,
        prefix="beamlines/bl832/processed",
        tags=["8.3.2-staff"],
        optional_tags=["bl832"],
    )

    assert entry_node.update_calls == [{"access_tags": ["8.3.2-staff", "old"]}]


# ---------------------------------------------------------------------------
# check_tags
# ---------------------------------------------------------------------------

def test_check_tags_returns_true_when_all_expected_present(mocker: MockFixture, tmp_path):
    """Subset semantics: ok iff expected_tags <= actual_tags."""
    h5 = tmp_path / "scan.h5"
    h5.touch()

    entry_node = MockNode(access_tags=["bl832", "raw", "extra"])
    prefix_node = MockNode()
    prefix_node.add_child("scan.h5", entry_node)
    client = build_prefix_chain(["beamlines"], prefix_node)

    mocker.patch("orchestration.tiled.from_uri", return_value=client)

    ok, actual = check_tags(
        path=h5,
        prefix="beamlines",
        expected_tags={"bl832", "raw"},
    )

    assert ok is True
    assert set(actual) == {"bl832", "raw", "extra"}


def test_check_tags_returns_false_when_tag_missing(mocker: MockFixture, tmp_path):
    """A single missing expected tag flips ok to False."""
    h5 = tmp_path / "scan.h5"
    h5.touch()

    entry_node = MockNode(access_tags=["bl832"])
    prefix_node = MockNode()
    prefix_node.add_child("scan.h5", entry_node)
    client = build_prefix_chain(["beamlines"], prefix_node)

    mocker.patch("orchestration.tiled.from_uri", return_value=client)

    ok, actual = check_tags(
        path=h5,
        prefix="beamlines",
        expected_tags={"bl832", "raw"},
    )

    assert ok is False
    assert actual == ["bl832"]


def test_check_tags_tiff_dir_uses_directory_name(mocker: MockFixture, tmp_path):
    """A TIFF directory is one entry keyed by the directory name."""
    tiff_dir = tmp_path / "tiffs"
    tiff_dir.mkdir()
    (tiff_dir / "frame_0000.tiff").touch()

    stack_node = MockNode(access_tags=["bl832"])
    prefix_node = MockNode()
    prefix_node.add_child("other_entry", MockNode(access_tags=["unrelated"]))
    prefix_node.add_child("tiffs", stack_node)
    client = build_prefix_chain(["beamlines", "bl832", "processed"], prefix_node)

    mocker.patch("orchestration.tiled.from_uri", return_value=client)

    ok, actual = check_tags(
        path=tiff_dir,
        prefix="beamlines/bl832/processed",
        expected_tags={"bl832"},
    )

    assert ok is True
    assert actual == ["bl832"]


def test_check_tags_no_tags_returns_empty(mocker: MockFixture, tmp_path):
    """An entry with no access tags yields ``[]`` and fails the check."""
    h5 = tmp_path / "scan.h5"
    h5.touch()

    entry_node = MockNode(access_tags=[])
    prefix_node = MockNode()
    prefix_node.add_child("scan.h5", entry_node)
    client = build_prefix_chain(["beamlines"], prefix_node)

    mocker.patch("orchestration.tiled.from_uri", return_value=client)

    ok, actual = check_tags(
        path=h5,
        prefix="beamlines",
        expected_tags={"bl832"},
    )

    assert ok is False
    assert actual == []


def test_check_tags_missing_entry_raises_key_error(mocker: MockFixture, tmp_path):
    """If the entry isn't present under the prefix, the lookup raises ``KeyError``."""
    h5 = tmp_path / "missing.h5"
    h5.touch()

    prefix_node = MockNode()
    prefix_node.add_child("other", MockNode())
    client = build_prefix_chain(["beamlines"], prefix_node)

    mocker.patch("orchestration.tiled.from_uri", return_value=client)

    with pytest.raises(KeyError):
        check_tags(
            path=h5,
            prefix="beamlines",
            expected_tags={"bl832"},
        )


# ---------------------------------------------------------------------------
# register_to_tiled flow
# ---------------------------------------------------------------------------

def test_register_to_tiled_flow_delegates_to_task(mocker: MockFixture, tmp_path):
    """The flow is a thin wrapper that just calls the task with the same args."""
    h5 = tmp_path / "scan.h5"
    h5.touch()

    mock_task = mocker.patch("orchestration.tiled.register_file_to_tiled")

    register_to_tiled(
        path=h5,
        prefix="beamlines/bl832",
        overwrite=True,
        tags=["bl832"],
    )

    mock_task.assert_called_once_with(
        h5,
        prefix="beamlines/bl832",
        overwrite=True,
        tags=["bl832"],
        optional_tags=None,
    )


def test_register_to_tiled_flow_coerces_string_path(mocker: MockFixture):
    """Passing a string should be coerced to ``Path`` before forwarding."""
    from pathlib import Path

    mock_task = mocker.patch("orchestration.tiled.register_file_to_tiled")

    register_to_tiled(path="/data/sample.h5", prefix="any")

    forwarded_path = mock_task.call_args.args[0]
    assert isinstance(forwarded_path, Path)
    assert forwarded_path == Path("/data/sample.h5")
