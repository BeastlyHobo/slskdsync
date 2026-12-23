"""Removing a playlist: only its own, chosen, unshared songs may be deleted."""
from pathlib import Path

import pytest


class NoThread:
    """Runs the slow half inline so tests can look at the outcome."""
    def __init__(self, target, args=(), daemon=None):
        self.start = lambda: target(*args)


@pytest.fixture()
def P(A, auth, tmp_path, monkeypatch):
    root = tmp_path / "music"
    root.mkdir()
    A.set_setting("library_path", str(root))
    calls = []

    class Slskd:
        def cancel_download(self, user, fn): calls.append(("download", user, fn))
        def cancel_search(self, sid): calls.append(("search", sid))

    monkeypatch.setattr(A, "SlskdClient", Slskd)
    monkeypatch.setattr(A.threading, "Thread", NoThread)
    monkeypatch.setattr(A, "_navidrome_delete_imported", lambda n: calls.append(("nav", n)))
    monkeypatch.setattr(A, "_navidrome_start_scan", lambda: None)

    class Env:
        pass
    e = Env()
    e.A, e.client, e.root, e.calls = A, auth, root, calls

    def sql(q, *args):
        conn = A.get_conn()
        cur = conn.execute(q, args)
        rows = cur.fetchall()
        conn.commit()
        conn.close()
        return rows if q.lstrip().upper().startswith("SELECT") else cur.lastrowid

    def playlist(name, *titles, source_type="playlist", url=None):
        jid = sql("INSERT INTO import_jobs(source,source_type,source_url,status,playlist_name)"
                  " VALUES('spotify',?,?,'done',?)", source_type,
                  f"http://x/{name}" if url is None else url, name)
        for t in titles:
            sql("INSERT INTO playlist_tracks(job_id,artist,title) VALUES(?,'Ar',?)", jid, t)
        return jid

    def song(title, job=None, row=True, ext="flac"):
        f = root / "Ar" / "Al" / f"{title}.{ext}"
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_bytes(b"x" * 10)
        sql("INSERT INTO library_index(artist,title,album,path) VALUES('Ar',?,'Al',?)", title, str(f))
        if job:
            sql("INSERT INTO download_history(artist,title,source,path,job_id) VALUES('Ar',?,'slskd',?,?)",
                title, str(f), job)
            if row:
                sql("INSERT INTO tracks(job_id,artist,title,slskd_state,local_path)"
                    " VALUES(?,'Ar',?,'completed',?)", job, title, str(f))
        return f

    def files(jid):
        return {x["title"]: x for x in auth.get(f"/api/playlists/{jid}/files").get_json()["files"]}

    def remove(jid, *paths):
        return auth.post(f"/api/playlists/{jid}/remove", json={"delete": [str(p) for p in paths]})

    e.sql, e.playlist, e.song, e.files, e.remove = sql, playlist, song, files, remove
    return e


def test_files_are_sorted_by_why_they_are_there(P):
    a, b = P.playlist("A", "Mine", "Shared", "Old"), P.playlist("B", "Shared (Remastered)")
    P.song("Mine", a, row=False)      # "Clear done" dropped the queue row; history remembers
    P.song("Shared", a)
    P.song("Old")
    P.song("Unrelated")
    got = P.files(a)
    assert {t: (f["downloaded"], f["also_in"]) for t, f in got.items()} == {
        "Mine": (True, None), "Shared": (True, "B"), "Old": (False, None)}
    assert got["Mine"]["size"] == 10
    assert b


def test_similar_titles_are_not_mistaken_for_the_playlists_song(P):
    a = P.playlist("A", "Alive")
    P.song("Alive and Kicking")
    assert P.files(a) == {}


def test_remove_keeping_songs(P):
    a = P.playlist("A", "Mine")
    f = P.song("Mine", a)
    m3u = P.root / "A.m3u"
    m3u.write_text("x")
    assert P.remove(a).get_json() == {"ok": True, "deleted": 0}
    assert f.exists() and not m3u.exists()
    assert ("nav", "A") in P.calls
    for table in ("import_jobs", "playlist_tracks", "tracks"):
        assert P.sql(f"SELECT * FROM {table}") == []
    assert len(P.sql("SELECT * FROM library_index")) == 1


def test_only_chosen_songs_are_deleted(P):
    a = P.playlist("A", "Bin", "Keep")
    bin_, keep = P.song("Bin", a), P.song("Keep", a)
    assert P.remove(a, bin_).get_json()["deleted"] == 1
    assert not bin_.exists() and keep.exists()
    assert [r["title"] for r in P.sql("SELECT title FROM library_index")] == ["Keep"]


def test_empty_folders_go_with_the_last_song(P):
    a = P.playlist("A", "Bin")
    f = P.song("Bin", a)
    P.remove(a, f)
    assert P.root.exists() and list(P.root.iterdir()) == []


def test_server_refuses_shared_foreign_and_outside_paths(P, tmp_path):
    a = P.playlist("A", "Mine", "Shared")
    P.playlist("B", "Shared")
    shared, other = P.song("Shared", a), P.song("Unrelated")
    outside = tmp_path / "secret.flac"
    outside.write_bytes(b"s")
    P.sql("INSERT INTO download_history(artist,title,source,path,job_id) VALUES('Ar','S','slskd',?,?)",
          str(outside), a)
    assert P.remove(a, shared, other, outside).get_json()["deleted"] == 0
    assert shared.exists() and other.exists() and outside.exists()


def test_shared_song_passes_to_the_playlist_that_is_left(P):
    a, b = P.playlist("A", "Shared", "Waiting"), P.playlist("B", "Shared", "Waiting")
    f = P.song("Shared", a, row=False)
    P.sql("INSERT INTO tracks(job_id,artist,title,slskd_state) VALUES(?,'Ar','Waiting','album_queued')", a)
    P.remove(a)
    assert P.files(b)["Shared"]["downloaded"] is True
    assert [tuple(r) for r in P.sql("SELECT job_id, slskd_state FROM tracks")] == [(b, "pending")]
    assert P.remove(b, f).get_json()["deleted"] == 1


def test_redownloaded_copy_counts_as_the_playlists(P):
    a = P.playlist("A", "Mine")
    old = P.song("Mine", a)
    old.unlink()
    P.sql("DELETE FROM library_index")
    redo = P.playlist("", source_type="redownload", url="")
    new = P.song("Mine", redo, ext="mp3")
    assert P.files(a)["Mine"]["downloaded"] is True
    P.remove(a, new)
    assert not new.exists()
    assert P.sql("SELECT * FROM tracks") == []      # or the song would still count as owned


def test_queue_is_dropped_and_transfers_cancelled(P):
    a = P.playlist("A", "D", "S")
    P.sql("INSERT INTO tracks(job_id,artist,title,slskd_state,slskd_download_user,slskd_download_filename)"
          " VALUES(?,'Ar','D','downloading','peer','d.flac')", a)
    P.sql("INSERT INTO tracks(job_id,artist,title,slskd_state,slskd_search_id) VALUES(?,'Ar','S','queued','s1')", a)
    P.remove(a)
    assert P.sql("SELECT * FROM tracks") == []
    assert ("download", "peer", "d.flac") in P.calls and ("search", "s1") in P.calls


def test_pending_replacement_of_a_deleted_song_is_dropped(P):
    a = P.playlist("A", "Bin")
    f = P.song("Bin", a)
    redo = P.playlist("", source_type="redownload", url="")
    P.sql("INSERT INTO tracks(job_id,artist,title,slskd_state,replace_path) VALUES(?,'Ar','Bin','pending',?)",
          redo, str(f))
    P.remove(a, f)
    assert P.sql("SELECT * FROM tracks") == []


def test_failed_delete_keeps_the_playlist(P, monkeypatch):
    a = P.playlist("A", "Bin", "Stuck")
    ok, stuck = P.song("Bin", a), P.song("Stuck", a)
    m3u = P.root / "A.m3u"
    m3u.write_text("x")
    real = Path.unlink

    def unlink(self, *args, **kw):
        if self.name == "Stuck.flac":
            raise PermissionError(13, "Permission denied")
        return real(self, *args, **kw)

    monkeypatch.setattr(Path, "unlink", unlink)
    r = P.remove(a, ok, stuck)
    assert r.status_code == 500 and "Permission denied" in r.get_json()["error"]
    assert set(P.files(a)) == {"Stuck"} and m3u.exists()
    assert len(P.sql("SELECT * FROM library_index")) == 1


def test_m3u_shared_by_name_is_rewritten_for_the_other_import(P):
    a, b = P.playlist("Same", "One", url="http://x/1"), P.playlist("Same", "Two", url="http://x/2")
    P.song("One", a)
    P.song("Two", b)
    P.remove(a)
    text = (P.root / "Same.m3u").read_text()
    assert "Two.flac" in text and "One.flac" not in text
    assert ("nav", "Same") not in P.calls


def test_a_sync_already_running_does_not_bring_it_back(P, monkeypatch):
    A = P.A
    a = P.playlist("A", "Mine")
    P.song("Mine", a)

    class Provider:
        def supports(self, url): return True

        def parse(self, url):
            P.remove(a)              # removed while the source was being fetched
            return "playlist", [A.TrackMeta("Ar", "Al", "New", 1)]

    monkeypatch.setattr(A, "_providers", [Provider()])
    assert A._sync_one_playlist(a, "A", "http://x/A")["skipped"] == "playlist was removed"
    A.write_playlist_m3u(a, "A")
    assert P.sql("SELECT * FROM tracks") == [] and not (P.root / "A.m3u").exists()


def test_unknown_playlist(P):
    assert P.remove(999).status_code == 404
    assert P.client.get("/api/playlists/999/files").status_code == 404
