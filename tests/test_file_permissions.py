"""
Tests that data products written by Astra are readable by other people.

Importing `astra` sets the umask to 022, so files and directories that Astra creates are readable
(and directories traversable) by group and other, whatever umask the job inherited.
"""
import os
os.environ["ASTRA_DATABASE_PATH"] = ":memory:"

import stat

import pytest


@pytest.fixture
def restrictive_umask():
    # Simulate a job that inherited a restrictive umask, then restore the original afterwards.
    original = os.umask(0o027)
    yield
    os.umask(original)


def test_import_sets_permissive_umask(restrictive_umask, tmp_path):
    import importlib
    import astra
    importlib.reload(astra)

    current = os.umask(0o022)
    assert current == 0o022

    directory = tmp_path / "a" / "b"
    os.makedirs(directory)
    path = directory / "product.fits"
    path.write_bytes(b"")

    for p in (tmp_path / "a", directory):
        assert stat.S_IMODE(os.stat(p).st_mode) == 0o755
    assert stat.S_IMODE(os.stat(path).st_mode) == 0o644
