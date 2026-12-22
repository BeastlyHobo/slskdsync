"""Replacing a library file must never leave the library worse off."""
import shutil

import pytest


def test_failed_copy_leaves_the_old_file_intact(A, tmp_path, monkeypatch):
    src, dst = tmp_path / "new.flac", tmp_path / "lib" / "song.flac"
    src.write_bytes(b"new" * 100)
    dst.parent.mkdir()
    dst.write_bytes(b"old")

    def dies_half_way(s, d):
        with open(d, "wb") as f:
            f.write(b"ne")
        raise OSError("No space left on device")

    monkeypatch.setattr(shutil, "copyfile", dies_half_way)
    with pytest.raises(OSError):
        A.Organizer.move_file(src, dst, force_overwrite=True)
    assert dst.read_bytes() == b"old"
    assert [p.name for p in dst.parent.iterdir()] == ["song.flac"]   # no stray partial
    assert src.exists()


def test_overwrite_swaps_in_the_new_file(A, tmp_path):
    src, dst = tmp_path / "new.flac", tmp_path / "lib" / "song.flac"
    src.write_bytes(b"new")
    dst.parent.mkdir()
    dst.write_bytes(b"old")
    assert A.Organizer.move_file(src, dst, force_overwrite=True) == (True, str(dst))
    assert dst.read_bytes() == b"new"
    assert not src.exists()
    assert [p.name for p in dst.parent.iterdir()] == ["song.flac"]


def test_cleanup_keeps_a_file_that_is_the_new_one_under_another_name(A, tmp_path):
    new = tmp_path / "Song.flac"
    new.write_bytes(b"new")
    alias = tmp_path / "song.flac"   # stands in for the same file on a case-insensitive share
    alias.hardlink_to(new)
    conn = A.get_conn()
    A._cleanup_replaced_file(conn, {"replace_path": str(alias)}, str(new))
    conn.close()
    assert alias.exists() and new.read_bytes() == b"new"
