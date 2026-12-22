"""Triage by ear: streaming a suspect file so it can be checked before deciding."""
import pytest


@pytest.fixture()
def lib(A, tmp_path):
    root = tmp_path / "music"
    root.mkdir()
    f = root / "Don't Stop #1.wav"   # quoting matters: the path travels in a query string
    f.write_bytes(b"RIFF" + bytes(2000))
    A.set_setting("library_path", str(root))
    return root, f


def test_audio_streams_the_file(auth, lib):
    _, f = lib
    r = auth.get("/api/library/audio", query_string={"path": str(f)})
    assert r.status_code == 200
    assert r.mimetype == "audio/wav"
    assert r.data == f.read_bytes()


def test_audio_answers_range_requests(auth, lib):
    _, f = lib
    r = auth.get("/api/library/audio", query_string={"path": str(f)},
                 headers={"Range": "bytes=0-1"})
    assert r.status_code == 206
    assert r.data == b"RI"
    assert r.headers["Content-Range"] == f"bytes 0-1/{f.stat().st_size}"


def test_audio_refuses_anything_outside_the_library(auth, lib, tmp_path):
    root, _ = lib
    secret = tmp_path / "secret.wav"
    secret.write_bytes(b"x")
    for path in (str(secret), str(root / ".." / "secret.wav"), ""):
        r = auth.get("/api/library/audio", query_string={"path": path})
        assert r.status_code == 400, path


def test_audio_refuses_non_audio_files(auth, lib):
    root, _ = lib
    (root / "notes.txt").write_text("hello")
    r = auth.get("/api/library/audio", query_string={"path": str(root / "notes.txt")})
    assert r.status_code == 400


def test_audio_missing_file_is_404(auth, lib):
    root, _ = lib
    r = auth.get("/api/library/audio", query_string={"path": str(root / "gone.wav")})
    assert r.status_code == 404


def test_attention_page_carries_the_deck(A, auth, lib):
    _, f = lib
    conn = A.get_conn()
    conn.execute("INSERT INTO library_index(artist,title,album,path,acoustid_score,acoustid_title)"
                 " VALUES('Fleetwood Mac',?,'Rumours',?,0.42,'</script>')", ("Don't Stop", str(f)))
    conn.commit(); conn.close()
    html = auth.get("/attention").get_data(as_text=True)
    assert 'id="tri-start"' in html
    deck = html.split('id="tri-data">')[1].split("</script>")[0]
    assert "\\u003c/script\\u003e" in deck          # tags can't end the data block
    assert A.json.loads(deck)[0]["path"] == str(f)


def test_attention_page_has_no_triage_without_suspects(auth, lib):
    assert 'id="tri-start"' not in auth.get("/attention").get_data(as_text=True)
