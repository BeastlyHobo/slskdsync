"""Peer reputation, and replacing wrong files only once the new copy verifies.

slskd and AcoustID are stubbed; the worker tick, files and DB are real.
"""
from datetime import datetime, timedelta

import pytest

OLD, NEW = b"old file bytes", b"new download bytes"


@pytest.fixture()
def B(A):
    """A with the reputation cache cleared (it outlives a test's DB)."""
    A._peer_rep_cache.update(at=0.0, rep={})
    yield A
    A._peer_rep_cache.update(at=0.0, rep={})


def sql(A, q, *args):
    conn = A.get_conn()
    rows = conn.execute(q, args).fetchall()
    conn.commit()
    conn.close()
    return rows


def hist(A, peer, score, path="/music/x.flac", source="slskd"):
    sql(A, "INSERT INTO download_history(artist,title,source,peer,path,acoustid_score)"
           " VALUES('Ar','T',?,?,?,?)", source, peer, path, score)


def rep(A):
    A._peer_rep_cache["at"] = 0.0
    conn = A.get_conn()
    try:
        return A._peer_reputation(conn)
    finally:
        conn.close()


# --- peer reputation -------------------------------------------------------

def test_reputation_maths(B):
    for i in range(3):
        hist(B, "good", 0.95, f"/m/g{i}")
    for i in range(9):
        hist(B, "great", 0.8, f"/m/gg{i}")
    hist(B, "bad", 0.0, "/m/b")
    hist(B, "bad", 0.49, "/m/b2")
    for i in range(5):
        hist(B, "awful", 0.1, f"/m/a{i}")
    for i, s in enumerate((None, -1, 0.5, 0.79)):       # none of these say anything
        hist(B, "neutral", s, f"/m/n{i}")
    hist(B, "rejected", 0.0, "")                        # a self-heal reject counts
    hist(B, "tidal", 0.0, "/m/t", source="monochrome")
    assert rep(B) == {"good": 6, "great": 10, "bad": -40, "awful": -60, "neutral": 0, "rejected": -20}


def test_flagged_file_counts_once_and_only_against_its_sender(B):
    hist(B, "first", 0.9, "/m/same")
    hist(B, "second", 0.2, "/m/same")      # replaced first's file; low AND flagged
    hist(B, "third", 0.9, "/m/other")      # verified, but the user says it's bad
    sql(B, "INSERT INTO bad_flags(path) VALUES('/m/same'),('/m/other')")
    assert rep(B) == {"first": 2, "second": -20, "third": -20}


class FakeSlskd:
    """Stands in for the network half of SlskdClient."""
    def __init__(self, A, monkeypatch):
        self.results, self.asked = [], []
        C = A.SlskdClient
        monkeypatch.setattr(C, "get_search_results", lambda s, sid: self.results)
        monkeypatch.setattr(C, "download_file",
                            lambda s, u, f, size: self.asked.append((u, f)) or (True, ""))
        monkeypatch.setattr(C, "get_user_transfers", lambda s, u: {})
        monkeypatch.setattr(C, "start_search", lambda s, m: (True, "sid", ""))
        monkeypatch.setattr(C, "start_search_raw", lambda s, q: (True, "sid", ""))


@pytest.fixture()
def slskd(B, monkeypatch):
    return FakeSlskd(B, monkeypatch)


def result(user, name="Ar/Al/Song.flac", speed=0, **kw):
    return {"username": user, "filename": name, "size": 1, "upload_speed": speed, **kw}


def queued(A, job, title="Song"):
    sql(A, "INSERT INTO tracks(job_id,artist,album,title,slskd_state,slskd_search_id)"
           " VALUES(?,'Ar','Al',?,'queued','sid')", job, title)


def test_bad_history_peer_loses_to_a_clean_one(B, job, slskd):
    slskd.results = [result("shady", speed=9e6), result("clean")]      # shady: +15 raw
    queued(B, job)
    hist(B, "shady", 0.0)
    B._worker_tick()
    assert [u for u, _ in slskd.asked] == ["clean"]


def test_without_history_the_better_file_still_wins(B, job, slskd):
    slskd.results = [result("clean"), result("fast", speed=9e6)]
    queued(B, job)
    B._worker_tick()
    assert [u for u, _ in slskd.asked] == ["fast"]


def test_reputation_neither_admits_nor_rejects_files(B, job, slskd):
    for i in range(5):
        hist(B, "saint", 0.99, f"/m/s{i}")
        hist(B, "shady", 0.0, f"/m/b{i}")
    slow = "Someone/Song.mp3"     # low-scoring but eligible: 30+30-40 = 20, minus 60
    slskd.results = [result("saint", "Ar/Al/Different.flac"), result("shady", slow)]
    queued(B, job)
    B._worker_tick()
    assert slskd.asked == [("shady", slow)]


def test_album_peer_choice_uses_reputation_but_needs_coverage(B, job, slskd):
    for i in range(5):
        hist(B, "shady", 0.0, f"/m/b{i}")
        hist(B, "saint", 0.9, f"/m/s{i}")
    titles = ["One", "Two", "Three"]

    def start():
        sql(B, "DELETE FROM tracks")
        slskd.asked.clear()
        sql(B, "UPDATE import_jobs SET album_search_id='sid', preferred_username=NULL")
        for t in titles:
            sql(B, "INSERT INTO tracks(job_id,artist,album,title,slskd_state)"
                   " VALUES(?,'Ar','Al',?,'album_queued')", job, t)
        B._worker_tick()
        return {u for u, _ in slskd.asked}

    shady = [result("shady", f"Ar/Al/{t}.flac", speed=9e6) for t in titles]
    slskd.results = shady + [result("clean", f"Ar/Al/{t}.flac") for t in titles]
    assert start() == {"clean"}
    # A great record is no use without the songs.
    slskd.results = shady + [result("saint", "Ar/Al/Nope.flac", has_slot=True)]
    assert start() == {"shady"}


def test_stats_show_peer_counts_and_ignore_rejected_copies(B, auth):
    hist(B, "peer1", 0.9, "/m/1")
    hist(B, "peer1", 0.0, "")
    page = auth.get("/stats").get_data(as_text=True)
    assert "1 ok" in page and "1 wrong" in page
    assert '<div class="st-num">1</div><div class="st-label">downloads, all time' in page
    assert page.count('class="st-recent-row"') == 1


# --- choosing what to heal -------------------------------------------------

@pytest.fixture()
def lib(B, tmp_path):
    root, watch = tmp_path / "music", tmp_path / "watch"
    root.mkdir(), watch.mkdir()
    B.set_setting("library_path", str(root))
    B.set_setting("download_watch_path", str(watch))
    B.set_setting("acoustid_api_key", "key")
    return root


def add(A, lib, title, score=0.0, ext=".flac", artist="Ar"):
    p = lib / "Ar" / "Al" / f"{title}{ext}"
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(OLD)
    sql(A, "INSERT INTO library_index(artist,album,title,path,acoustid_score) VALUES(?,'Al',?,?,?)",
        artist, title, str(p), score)
    return str(p)


def test_heal_queues_wrong_and_flagged_files(B, lib):
    low = add(B, lib, "Low", 0.2)
    flagged = add(B, lib, "Flagged", 0.95)
    add(B, lib, "Fine", 0.9), add(B, lib, "Unknown", -1), add(B, lib, "Unchecked", None)
    sql(B, "INSERT INTO bad_flags(path) VALUES(?)", flagged)
    hist(B, "sender", 0.2, low)
    res = B.self_heal_run()
    assert (res["ok"], res["queued"], res["message"]) == (True, 2, "Queued 2 replacements")
    rows = {r["replace_path"]: r for r in sql(B, "SELECT * FROM tracks")}
    assert set(rows) == {low, flagged}
    assert all(r["verify_replace"] == 1 and r["force_overwrite"] == 1
               and r["slskd_state"] == "pending" for r in rows.values())
    assert rows[low]["slskd_tried_users"] == "sender"      # not from the same peer again
    # A second press doesn't queue them twice.
    res = B.self_heal_run()
    assert (res["queued"], res["skipped_in_flight"]) == (0, 2)


def test_heal_exclusions(B, lib):
    ok = add(B, lib, "Ok")
    gone = add(B, lib, "Gone")
    spent = add(B, lib, "Spent")
    busy = add(B, lib, "Busy")
    add(B, lib, "Nameless", artist="")
    (lib / "Ar" / "Al" / "Gone.flac").unlink()
    sql(B, "INSERT INTO ok_flags(path) VALUES(?)", ok)
    sql(B, "INSERT INTO bad_flags(path) VALUES(?)", ok)    # flagged bucket honours ok_flags too
    sql(B, "INSERT INTO heal_attempts(path,attempts) VALUES(?,2)", spent)
    sql(B, "INSERT INTO tracks(job_id,artist,title,slskd_state,replace_path)"
           " VALUES(1,'Ar','Busy','downloading',?)", busy)
    res = B.self_heal_run()
    assert res["queued"] == 0
    assert [res[f"skipped_{k}"] for k in
            ("ok", "missing", "attempts", "in_flight", "no_metadata")] == [1, 1, 1, 1, 1]
    assert "already tried twice" in res["message"]
    assert gone


def test_heal_gives_up_after_two_attempts(B, lib):
    path = add(B, lib, "Song")
    for n in (1, 2):
        assert B.self_heal_run()["queued"] == 1
        assert sql(B, "SELECT attempts FROM heal_attempts WHERE path=?", path)[0][0] == n
        sql(B, "UPDATE tracks SET slskd_state='failed'")
    assert B.self_heal_run()["queued"] == 0


def test_heal_limit_and_missing_key(B, lib, auth):
    for i in range(12):
        add(B, lib, f"S{i}")
    B.set_setting("acoustid_api_key", "")
    r = auth.post("/api/library/self-heal").get_json()
    assert r["ok"] is False and r["queued"] == 0 and "AcoustID key" in r["message"]
    assert sql(B, "SELECT COUNT(*) FROM tracks")[0][0] == 0
    B.set_setting("acoustid_api_key", "key")
    assert auth.post("/api/library/self-heal").get_json() == {
        "ok": True, "queued": 10, "message": "Queued 10 replacements"}


def test_daily_run_is_off_by_default_and_once_a_day(B, monkeypatch):
    runs = []
    monkeypatch.setattr(B, "self_heal_run", lambda: runs.append(1))
    B._maybe_self_heal()
    assert not runs
    B.set_setting("self_heal", "1")
    B._maybe_self_heal()
    B._maybe_self_heal()
    assert len(runs) == 1
    B.set_setting("last_self_heal", (datetime.utcnow() - timedelta(hours=25)).isoformat())
    B._maybe_self_heal()
    assert len(runs) == 2


# --- replacing only what verified ------------------------------------------

@pytest.fixture()
def heal(B, lib, slskd, monkeypatch):
    """One wrong file with its replacement queued. deliver() drops a copy from
    a peer into the watch folder and ticks the worker."""
    class H:
        pass
    h = H()
    h.path = add(B, lib, "Song")
    h.old = lib / "Ar" / "Al" / "Song.flac"
    h.watch = lib.parent / "watch"
    h.seen = []
    assert B.self_heal_run()["queued"] == 1

    def deliver(peer, score, name="Song.flac"):
        sql(B, "UPDATE tracks SET slskd_state='downloading', slskd_download_user=?,"
               " slskd_download_filename=?", peer, f"x\\{name}")
        (h.watch / name).write_bytes(NEW)

        def verify(path, artist, title):
            h.seen.append((str(path), h.old.read_bytes() if h.old.exists() else None))
            return score, "Heard", "Someone"
        monkeypatch.setattr(B._acoustid, "verify_detail", verify)
        B._worker_tick()
        return sql(B, "SELECT * FROM tracks")[0]
    h.deliver = deliver
    return h


@pytest.mark.parametrize("score", [None, -1.0, 0.0, 0.49])
def test_unverified_copy_leaves_the_old_file_alone(B, heal, score):
    stat = heal.old.stat()
    t = heal.deliver("p1", score)
    assert heal.old.read_bytes() == OLD
    assert (heal.old.stat().st_mtime_ns, heal.old.stat().st_ino) == (stat.st_mtime_ns, stat.st_ino)
    assert [p.name for p in heal.old.parent.iterdir()] == ["Song.flac"]
    assert not list(heal.watch.iterdir())                       # reject cleaned up
    assert (t["slskd_state"], t["slskd_tried_users"], t["slskd_search_id"],
            t["slskd_download_user"]) == ("pending", "p1", None, None)
    h = sql(B, "SELECT * FROM download_history")[0]
    assert (h["peer"], h["path"], h["acoustid_score"]) == ("p1", "", score)
    # still listed as wrong, with its verdict
    assert sql(B, "SELECT acoustid_score FROM library_index WHERE path=?", heal.path)[0][0] == 0.0


@pytest.mark.parametrize("name", ["Song.flac", "Song.mp3"])
def test_verified_copy_replaces_the_old_file(B, heal, name):
    sql(B, "INSERT INTO ok_flags(path) VALUES(?)", heal.path)
    t = heal.deliver("p1", 0.5, name)
    # fingerprinted once, in the watch folder, while the old file was intact
    assert heal.seen == [(str(heal.watch / name), OLD)]
    new = heal.old.with_name(name)
    assert [p.name for p in new.parent.iterdir()] == [name]
    assert new.read_bytes() == NEW
    assert (t["slskd_state"], t["local_path"], t["acoustid_score"]) == ("completed", str(new), 0.5)
    assert [(r["path"], r["acoustid_score"]) for r in sql(B, "SELECT * FROM library_index")] == [(str(new), 0.5)]
    for table in ("ok_flags", "bad_flags", "heal_attempts"):
        assert not sql(B, f"SELECT * FROM {table}")


def test_fourth_bad_copy_ends_failed_not_needs_search(B, heal):
    states = [heal.deliver(f"p{i}", 0.0)["slskd_state"] for i in range(1, 5)]
    assert states == ["pending"] * 3 + ["failed"]
    t = sql(B, "SELECT * FROM tracks")[0]
    assert t["slskd_error"] == "No verified copy found — kept the existing file"
    assert heal.old.read_bytes() == OLD


@pytest.mark.parametrize("results", [[], [result("p1")]])
def test_search_dead_ends_also_fail_quietly(B, heal, slskd, results):
    """Nothing found, or only peers already tried: other tracks go to
    needs_search here, a self-heal must not."""
    heal.deliver("p1", 0.0)
    slskd.results = results
    for _ in range(4):
        B._worker_tick()
    t = sql(B, "SELECT * FROM tracks")[0]
    assert (t["slskd_state"], t["slskd_error"]) == (
        "failed", "No verified copy found — kept the existing file")


def test_retrying_a_failed_heal_still_replaces_only_verified(B, auth, heal, monkeypatch):
    sql(B, "UPDATE tracks SET slskd_state='failed'")
    monkeypatch.setattr(B.SlskdClient, "cancel_search", lambda *a: None)
    auth.post("/api/tracks/1/retry")
    t = sql(B, "SELECT * FROM tracks")[0]
    assert (t["verify_replace"], t["force_overwrite"], t["replace_path"]) == (1, 1, heal.path)
    heal.deliver("p1", 0.0)
    assert heal.old.read_bytes() == OLD
    heal.deliver("p2", 0.9)
    assert heal.old.read_bytes() == NEW


def test_ordinary_redownload_is_unchanged(B, lib, slskd, auth, monkeypatch):
    path = add(B, lib, "Song")
    hist(B, "sender", 0.0, path)
    auth.post("/api/library/redownload", json={
        "artist": "Ar", "title": "Song", "album": "Al", "old_path": path, "query": "q"})
    t = sql(B, "SELECT * FROM tracks")[0]
    assert (t["verify_replace"], t["force_overwrite"], t["replace_path"], t["custom_search"],
            t["slskd_tried_users"]) == (0, 1, path, "q", "sender")
    sql(B, "UPDATE tracks SET slskd_state='downloading'")
    (lib.parent / "watch" / "Song.flac").write_bytes(NEW)
    monkeypatch.setattr(B._acoustid, "verify_detail", lambda *a: (0.0, "", ""))
    B._worker_tick()
    assert sql(B, "SELECT slskd_state FROM tracks")[0][0] == "completed"


# --- mark-ok and the attention lists ---------------------------------------

def test_mark_ok(B, lib, auth):
    path = add(B, lib, "Song", 0.1)
    sql(B, "INSERT INTO bad_flags(path) VALUES(?)", path)
    items = lambda: B._attention_items(B.get_conn())
    assert auth.post("/api/library/mark-ok", json={"path": path, "ok": True}).get_json() == {"ok": True}
    assert items()["low"] == items()["flagged"] == []
    auth.post("/api/library/mark-ok", json={"path": path, "ok": False})
    assert [(t["path"], t["in_flight"]) for t in items()["low"]] == [(path, False)]
    # flagging it bad afterwards overrides an earlier "it's fine"
    auth.post("/api/library/mark-ok", json={"path": path, "ok": True})
    auth.post("/api/library/flag-bad", json={"path": path, "flagged": True})
    assert B.self_heal_run()["queued"] == 1
    assert [t["in_flight"] for t in items()["flagged"]] == [True]
    page = auth.get("/attention").get_data(as_text=True)
    assert "Replacing…</span>" in page


def test_mark_ok_refuses_paths_outside_the_library(B, lib, auth, tmp_path):
    (tmp_path / "x.flac").write_bytes(b"x")
    r = auth.post("/api/library/mark-ok", json={"path": str(tmp_path / "x.flac"), "ok": True})
    assert r.status_code == 400 and not sql(B, "SELECT * FROM ok_flags")


def test_settings_toggle_saves(B, auth):
    assert 'name="self_heal" value="0"' in auth.get("/settings").get_data(as_text=True)
    auth.post("/settings", data={"self_heal": "1"})
    assert B.get_setting("self_heal") == "1"
    assert 'aria-checked="true"' in auth.get("/settings").get_data(as_text=True)
