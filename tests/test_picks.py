"""Picked for You: ratings steer it, and the LLM can only choose real songs."""
import json

import pytest


class NoThread:
    def __init__(self, target, args=(), daemon=None):
        self.start = lambda: target(*args)


def song(artist, title):
    return {"artist": artist, "title": title, "album": "Al", "cover": "", "duration": 200}


@pytest.fixture()
def P(A, auth, tmp_path, monkeypatch):
    root = tmp_path / "music"
    root.mkdir()
    A.set_setting("library_path", str(root))
    A.set_setting("listenbrainz_username", "me")
    A.set_setting("navidrome_url", "")
    A._picks_state.update(running=False, ok=True, message="")
    A._lib_keys_cache["at"] = 0.0
    monkeypatch.setattr(A.threading, "Thread", NoThread)
    real_scan = A.scan_library
    monkeypatch.setattr(A, "scan_library", lambda: None)
    monkeypatch.setattr(A, "_navidrome_start_scan", lambda: None)
    monkeypatch.setattr(A, "_cancel_queue_rows", lambda *a: None)

    class Env:
        top, recs, fresh, catalogue = [], [], [], []
        prompt = None
    e = Env()
    lb = A._listenbrainz_client
    monkeypatch.setattr(lb, "get_recommendations", lambda u, limit: e.top)
    monkeypatch.setattr(lb, "get_cf_recommendations", lambda u, limit: (e.recs, ""))
    monkeypatch.setattr(lb, "get_weekly_playlists", lambda u, limit: {"exploration": e.fresh})
    monkeypatch.setattr(A._deezer, "search_tracks", lambda q, n: e.catalogue)

    def sql(q, *args):
        conn = A.get_conn()
        rows = conn.execute(q, args).fetchall()
        conn.commit()
        conn.close()
        return rows

    def own(artist, title, **cols):
        f = root / artist / f"{title}.mp3"
        f.parent.mkdir(exist_ok=True)
        f.write_bytes(b"x")
        cols = {"artist": artist, "title": title, "path": str(f), **cols}
        sql(f"INSERT INTO library_index({','.join(cols)}) VALUES({','.join('?' * len(cols))})", *cols.values())
        A._lib_keys_cache["at"] = 0.0
        return f

    def dislikes():
        conn = A.get_conn()
        A._sync_dislikes(conn)
        conn.commit()
        conn.close()

    def llm(answer):
        A.set_setting("ollama_url", "http://llm")

        def ask(system, user, schema, timeout):
            e.prompt = user
            if isinstance(answer, Exception):
                raise answer
            return answer(user) if callable(answer) else answer
        monkeypatch.setattr(A, "_ollama_json", ask)

    e.A, e.auth, e.root, e.sql, e.own, e.dislikes, e.llm, e.scan = A, auth, root, sql, own, dislikes, llm, real_scan
    e.titles = lambda: [r["title"] for r in sql("SELECT title FROM playlist_tracks ORDER BY id")]
    e.queue = lambda: [r["title"] for r in sql("SELECT title FROM tracks ORDER BY id")]
    return e


def test_half_owned_half_new_and_only_new_songs_are_queued(P):
    for i in range(20):
        P.own(f"Own{i}", f"O{i}")
        P.recs.append(song(f"New{i}", f"N{i}"))
    res = P.A.make_picks()
    assert res["ok"] and "30 songs picked, 15 of them new" in res["message"]
    titles = P.titles()
    assert len(titles) == 30 and sum(t[0] == "O" for t in titles) == 15
    assert len(P.queue()) == 15 and all(t[0] == "N" for t in P.queue())
    m3u = (P.root / "Picked for You.m3u").read_text()
    assert m3u.count(".mp3") == 15                       # playable straight away


def test_ratings_decide_what_can_be_picked(P):
    P.own("A", "Loved", user_rating=5)
    P.own("B", "Hearted", starred=1)
    P.own("C", "Tired", user_rating=3)
    P.own("D", "Hated", user_rating=1)
    P.own("E", "Meh", user_rating=2)
    P.own("F", "Just played", last_played="2999-01-01 00:00:00")
    P.own("G", "Wrong file", acoustid_score=0.0)
    P.recs = [song("D", "More by D"), song("C", "More by C"), song("A", "Loved (Remastered)")]
    P.dislikes()
    P.A.make_picks()
    assert set(P.titles()) == {"Loved", "Hearted", "More by C"}   # 3 stars doesn't count against C


def test_llm_choice_order_and_reasons_are_used(P):
    for i in range(20):
        P.own(f"Own{i}", f"O{i}")
        P.recs.append(song(f"New{i}", f"N{i}"))
    P.llm({"picks": [{"id": "B20", "reason": "Because of Own1"}, {"id": "B999", "reason": "made up"},
                     {"id": "B20", "reason": "twice"}, "junk"], "ideas": []})
    P.A.make_picks()
    assert P.queue()[0] == "N19" and len(P.queue()) == 15        # topped up to the full number
    assert P.sql("SELECT reason FROM picks WHERE title='N19'")[0]["reason"] == "Because of Own1"


def test_llm_ideas_must_exist_in_the_catalogue(P):
    P.own("A", "One", user_rating=5)
    P.llm({"picks": [{"id": "A1", "reason": "r"}],
           "ideas": [{"artist": "Real", "title": "Song", "reason": "fits"},
                     {"artist": "Fake", "title": "Invented", "reason": "fits"},
                     {"artist": "A", "title": "One", "reason": "owned"}]})
    P.catalogue = [song("Real", "Song"), song("A", "One")]
    P.A.make_picks()
    assert P.queue() == ["Song"]


def test_llm_is_told_the_taste(P):
    P.own("Fan", "Loved", user_rating=5)
    P.own("Foe", "Hated", user_rating=1)
    P.dislikes()
    P.top = [song("Fan", "On repeat")]
    P.llm({"picks": [{"id": "A1", "reason": "r"}], "ideas": []})
    P.A.make_picks()
    assert "stars or hearted: Fan - Loved" in P.prompt and "(dislikes): Foe - Hated" in P.prompt
    assert "this month: Fan - On repeat" in P.prompt


def test_playlist_is_still_made_when_the_llm_is_off(P):
    P.own("A", "One")
    P.llm(ConnectionError("off"))
    res = P.A.make_picks()
    assert res["ok"] and "couldn't be reached" in res["message"] and P.titles() == ["One"]


def test_next_week_replaces_the_playlist_without_repeats(P):
    for i in range(60):
        P.recs.append(song(f"New{i}", f"N{i}"))
    P.A.make_picks()
    first = set(P.titles())
    P.A.make_picks()
    second = set(P.titles())
    assert len(first) == len(second) == 30              # nothing owned, so all new
    assert not first & second
    assert set(P.queue()) == second
    assert len(P.sql("SELECT id FROM import_jobs")) == 1


def test_nothing_to_pick_keeps_the_old_playlist_and_retries_tomorrow(P):
    P.own("A", "One")
    P.A.make_picks()
    r = P.auth.post("/api/picks").get_json()        # "One" was only just picked
    assert r["ok"] is False and "Nothing to pick" in r["message"]
    assert P.titles() == ["One"]
    last = P.A.datetime.fromisoformat(P.A.get_setting("last_picks"))
    assert 5.9 < (P.A.datetime.utcnow() - last).total_seconds() / 86400 < 6.1


def test_weekly_run_waits_for_the_switch_and_a_week(P, monkeypatch):
    runs = []
    monkeypatch.setattr(P.A, "make_picks", lambda: runs.append(1) or {"ok": True, "message": ""})
    P.A._maybe_make_picks()
    assert runs == []
    P.auth.post("/api/picks/weekly", json={"on": True})
    P.A._maybe_make_picks()
    P.A._maybe_make_picks()
    assert runs == [1]


def test_low_rating_drops_a_song_from_the_current_playlist(P):
    P.own("A", "One")
    P.own("B", "Two")
    P.A.make_picks()
    P.sql("UPDATE library_index SET user_rating=2 WHERE title='Two'")
    P.dislikes()
    P.A._drop_disliked_picks()
    assert P.titles() == ["One"]
    assert "Two" not in (P.root / "Picked for You.m3u").read_text()


def test_scan_reads_hearts_plays_and_dislikes(P, monkeypatch):
    a, b = P.own("A", "One"), P.own("B", "Two")
    P.A.set_setting("navidrome_url", "http://nav")
    P.A.set_setting("navidrome_user", "u")
    songs = [{"artist": "A", "title": "One", "path": str(a), "starred": "2026-01-01T00:00:00Z",
              "playCount": 7, "played": "2026-02-03T04:05:06Z"},
             {"artist": "B", "title": "Two", "path": str(b), "userRating": 1}]

    class R:
        def json(self): return {"subsonic-response": {"status": "ok", "searchResult3": {"song": songs}}}
    monkeypatch.setattr(P.A.requests, "get", lambda *a, **k: R())
    P.scan()
    rows = {r["title"]: r for r in P.sql("SELECT * FROM library_index")}
    assert (rows["One"]["starred"], rows["One"]["play_count"], rows["One"]["last_played"]) == (1, 7, "2026-02-03 04:05:06")
    assert [r["title"] for r in P.sql("SELECT * FROM dislikes")] == ["Two"]
    songs[1]["userRating"] = 4          # changed their mind
    P.scan()
    assert P.sql("SELECT * FROM dislikes") == []


def test_only_low_rated_files_can_be_deleted_and_they_stay_away(P, monkeypatch):
    bad, good = P.own("A", "Bad", user_rating=2), P.own("B", "Good", user_rating=3)
    P.dislikes()
    assert "Rated 1–2 stars (1)" in P.auth.get("/picks").get_data(as_text=True)
    r = P.auth.post("/api/library/disliked/delete", json={"paths": [str(bad), str(good)]}).get_json()
    assert r == {"ok": True, "deleted": 1}
    assert not bad.exists() and good.exists()
    P.dislikes()                                        # the next scan
    P.recs = [song("A", "Bad"), song("Z", "Other")]
    P.A.make_picks()
    assert "Bad" not in P.titles() and "Other" in P.titles()

    # A playlist that contains it must not fetch it back every night either.
    jid = P.A.get_conn().execute("SELECT id FROM import_jobs").fetchone()[0]

    class Provider:
        def supports(self, url): return True
        def parse(self, url): return "playlist", [P.A.TrackMeta("A", "Al", "Bad", 1)]
    monkeypatch.setattr(P.A, "_providers", [Provider()])
    assert P.A._sync_one_playlist(jid, "x", "http://x")["new"] == 0


def test_removing_the_playlist_unticks_liked_songs_and_stops_the_weekly_run(P):
    P.recs = [song("N", "Liked"), song("M", "Unrated")]
    P.A.set_setting("picks_weekly", "1")
    P.A.make_picks()
    jid = P.sql("SELECT id FROM import_jobs")[0]["id"]
    for ar, t, rating in (("N", "Liked", 5), ("M", "Unrated", None)):
        f = P.own(ar, t, user_rating=rating)
        P.sql("INSERT INTO download_history(artist,title,source,path,job_id) VALUES(?,?,'slskd',?,?)", ar, t, str(f), jid)
    files = {f["title"]: f for f in P.auth.get(f"/api/playlists/{jid}/files").get_json()["files"]}
    assert files["Liked"]["liked"] and not files["Unrated"]["liked"]
    P.auth.post(f"/api/playlists/{jid}/remove", json={"delete": []})
    assert P.A.get_setting("picks_weekly") == "0"
    assert P.auth.get("/picks").status_code == 200


def test_a_pick_that_cannot_be_found_is_not_the_users_job(P):
    P.recs = [song("N", "Rare")]
    P.A.make_picks()
    P.sql("UPDATE tracks SET slskd_state='needs_search'")
    conn = P.A.get_conn()
    assert P.A._attention_items(conn)["needs"] == []
    conn.close()
    assert "Not found" in P.auth.get("/picks").get_data(as_text=True)
