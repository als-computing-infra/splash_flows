"""Unit tests for ``orchestration.tiled``.

Tests run inside a Prefect ephemeral server (``prefect_test_harness``) so the
real task engine is exercised, but Tiled itself is mocked — no real Tiled
server, no network calls.

Coverage:
  - ``register_file_to_tiled``: h5, zarr and TIFF-directory registration with
    access tags, ``str`` path coercion, existing entries (tag merge, no-op,
    overwrite), failure propagation, missing prefix.
  - ``check_tags``: tags present, tag missing, TIFF directory keyed by name,
    no tags, missing entry raises ``KeyError``.
  - ``register_to_tiled`` flow: delegates with the right args, coerces ``str``.
"""
import warnings

from prefect.testing.utilities import prefect_test_harness
import pytest
from pytest_mock import MockFixture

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
    """

    def __init__(self, access_tags=None, uri="http://tiled.test/node"):
        self.access_tags = list(access_tags or [])
        self.uri = uri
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

    def register(self, *uris, key=None, access_tags=None):
        self.register_calls.append({"uris": uris, "key": key, "access_tags": access_tags})
        return self.add_child(key, MockNode(access_tags=access_tags))

    def update_metadata(self, access_tags=None):
        self.update_calls.append({"access_tags": access_tags})
        self.access_tags = list(access_tags)

    def delete(self, **kwargs):
        self.delete_calls.append(kwargs)
        del self._parent._children[self._key]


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
    client = build_prefix_chain(["beamlines", "bl832", "scratch"], prefix_node)
    mocker.patch("orchestration.tiled.from_uri", return_value=client)

    register_file_to_tiled(
        path=zarr,
        prefix="beamlines/bl832/scratch",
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
    client = build_prefix_chain(["beamlines", "bl832", "scratch"], prefix_node)
    mocker.patch("orchestration.tiled.from_uri", return_value=client)

    register_file_to_tiled(
        path=tiff_dir,
        prefix="beamlines/bl832/scratch",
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
    client = build_prefix_chain(["beamlines", "bl832", "scratch"], prefix_node)
    mocker.patch("orchestration.tiled.from_uri", return_value=client)

    register_file_to_tiled(path=tiff_dir, prefix="beamlines/bl832/scratch", tags=["bl832"])
    register_file_to_tiled(path=zarr, prefix="beamlines/bl832/scratch", tags=["bl832"])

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
    mocker.patch.object(
        prefix_node, "register", side_effect=ValueError("tag='nope' is not defined")
    )

    with pytest.raises(ValueError, match="is not defined"):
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
    client = build_prefix_chain(["beamlines", "bl832", "scratch"], prefix_node)

    mocker.patch("orchestration.tiled.from_uri", return_value=client)

    ok, actual = check_tags(
        path=tiff_dir,
        prefix="beamlines/bl832/scratch",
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
    )


def test_register_to_tiled_flow_coerces_string_path(mocker: MockFixture):
    """Passing a string should be coerced to ``Path`` before forwarding."""
    from pathlib import Path

    mock_task = mocker.patch("orchestration.tiled.register_file_to_tiled")

    register_to_tiled(path="/data/sample.h5", prefix="any")

    forwarded_path = mock_task.call_args.args[0]
    assert isinstance(forwarded_path, Path)
    assert forwarded_path == Path("/data/sample.h5")
