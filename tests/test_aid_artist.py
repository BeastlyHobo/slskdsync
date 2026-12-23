"""A fingerprint that finds the right title under another artist credit is not
a wrong song: cast albums, soundtracks and collaborations are full of them."""
import pytest

OTHER = -2.0


@pytest.mark.parametrize("tagged,heard,score", [
    (("Lin-Manuel Miranda", "You'll Be Back"), ("Jonathan Groff & Cast", "You’ll Be Back"), OTHER),
    (("Elton John, Dua Lipa", "Cold Heart"), ("Dua Lipa & Elton John", "Cold Heart"), 0.9),
    (("Idina Menzel feat. Kristen Bell", "X Song"), ("Kristen Bell; Idina Menzel", "X Song"), 0.9),
    (("Alan Menken", "Belle (Reprise)"), ("Paige O'Hara", "Belle"), OTHER),
    (("Lin-Manuel Miranda", "Helpless"), ("Phillipa Soo", "Satisfied"), 0.0),
    (("Home Band", "Home"), ("Kanye West", "Homecoming"), 0.0),     # contained, not the same
    (("AC/DC", "T.N.T."), ("ACDC", "TNT"), 0.9),
])
def test_verdict(A, tagged, heard, score):
    assert A._aid_verdict([(0.9, heard[1], heard[0])], *tagged)[0] == score


def test_a_matching_artist_further_down_beats_a_different_one_on_top(A):
    v = A._aid_verdict([(0.9, "Hallelujah", "Leonard Cohen"), (0.8, "Hallelujah", "Jeff Buckley")],
                       "Jeff Buckley", "Hallelujah")
    assert v == (0.8, "Hallelujah", "Jeff Buckley")


@pytest.fixture()
def lib(A):
    """Three files an older version called wrong, all from one peer."""
    conn = A.get_conn()
    for path, artist, title, ht, ha in [
        ("/m/cast.flac", "Lin-Manuel Miranda", "You'll Be Back", "You’ll Be Back", "Jonathan Groff"),
        ("/m/duet.flac", "Elton John, Dua Lipa", "Cold Heart", "Cold Heart", "Dua Lipa & Elton John"),
        ("/m/wrong.flac", "Queen", "Innuendo", "Yellow", "Coldplay"),
    ]:
        conn.execute("INSERT INTO library_index(artist,title,path,acoustid_score,acoustid_title,acoustid_artist)"
                     " VALUES(?,?,?,0,?,?)", (artist, title, path, ht, ha))
        conn.execute("INSERT INTO download_history(artist,title,source,peer,path,acoustid_score)"
                     " VALUES(?,?,'slskd','peer',?,0)", (artist, title, path))
    conn.commit()
    conn.close()
    A.init_db()          # what an upgrade does
    A._peer_rep_cache.update(at=0.0, rep={})
    yield A
    A._peer_rep_cache.update(at=0.0, rep={})


def test_upgrade_resorts_stored_verdicts(lib):
    conn = lib.get_conn()
    got = {r["path"]: r["acoustid_score"] for r in conn.execute("SELECT * FROM library_index")}
    assert got == {"/m/cast.flac": OTHER, "/m/duet.flac": None, "/m/wrong.flac": 0.0}
    att = lib._attention_items(conn)
    assert [t["path"] for t in att["low"]] == ["/m/wrong.flac"]
    assert [t["path"] for t in att["other_artist"]] == ["/m/cast.flac"]
    assert lib._peer_reputation(conn) == {"peer": -20}      # was -60
    conn.close()


def test_only_the_wrong_song_is_replaced_or_counted(lib, auth, monkeypatch):
    lib.set_setting("acoustid_api_key", "k")
    monkeypatch.setattr(lib, "_library_file", lambda p: (p, None))
    assert lib.self_heal_run()["queued"] == 1
    assert "<strong>1</strong>" in auth.get("/").get_data(as_text=True)
    html = auth.get("/attention").get_data(as_text=True)
    assert "Same song, different artist?" in html and "Check 1 by ear" in html


def test_keep_clears_it(lib, auth):
    conn = lib.get_conn()
    conn.execute("INSERT INTO ok_flags(path) VALUES('/m/cast.flac')")
    conn.commit()
    assert lib._attention_items(conn)["other_artist"] == []
    conn.close()
