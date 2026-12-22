"""The optional Ollama features: search suggestions and picking a file the
filename rules rejected."""
import json

import pytest


class Reply:
    def __init__(self, content="", status=200, body=None):
        self.status_code, self.text = status, content
        self._body = body or {"message": {"content": content}}

    def json(self):
        return self._body

    def raise_for_status(self):
        pass


@pytest.fixture()
def llm(A, monkeypatch):
    """Ollama configured; set llm["reply"] (a Reply, or an exception to raise)."""
    A.set_setting("ollama_url", "192.168.1.50:11434/")
    state = {"reply": None, "calls": []}

    def post(url, json=None, timeout=None, **kw):
        state["calls"].append((url, json))
        if isinstance(state["reply"], Exception):
            raise state["reply"]
        return state["reply"]

    monkeypatch.setattr(A.requests, "post", post)
    return state


def _file(name, user="peer", **kw):
    return {"username": user, "filename": name, "size": 1, "length": 200, **kw}


NUMBERED = _file(r"Music\Artist - Album\07.flac")
OTHER = _file(r"Music\Artist - Album\08 - Something Else.flac", user="peer2")


@pytest.fixture()
def tick(A, job, monkeypatch, tmp_path):
    """Run one worker tick for queued tracks; returns (rows, downloads)."""
    A.set_setting("download_watch_path", str(tmp_path))
    got = []
    monkeypatch.setattr(A.SlskdClient, "download_file",
                        lambda self, u, f, s: got.append((u, f)) or (True, "ok"))
    monkeypatch.setattr(A.SlskdClient, "get_user_transfers", lambda self, u: {})

    def run(results, n=1, **cols):
        monkeypatch.setattr(A.SlskdClient, "get_search_results", lambda self, sid: results)
        row = {"job_id": job, "artist": "Artist", "album": "Album", "title": "Wanted Song",
               "track_number": 7, "duration": 200, "slskd_state": "queued",
               "slskd_search_id": "s", "slskd_search_attempt": 1, **cols}
        conn = A.get_conn()
        for _ in range(n):
            conn.execute(f"INSERT INTO tracks({','.join(row)}) VALUES({','.join('?' * len(row))})",
                         tuple(row.values()))
        conn.commit()
        A._worker_tick()
        rows = conn.execute("SELECT * FROM tracks ORDER BY id").fetchall()
        conn.close()
        return rows, got
    return run


def test_suggest_calls_ollama_and_tolerates_text_around_the_json(A, auth, job, llm):
    llm["reply"] = Reply('Sure:\n```json\n{"queries": [{"q": "a b", "why": "x"}, {"q": ""}, 3]}\n```')
    conn = A.get_conn()
    conn.execute("INSERT INTO tracks(job_id,artist,title) VALUES(?,'A','T')", (job,))
    conn.commit(); conn.close()
    r = auth.post("/api/tracks/1/ai-suggest").get_json()
    assert r == {"ok": True, "suggestions": [{"q": "a b", "why": "x"}]}
    url, body = llm["calls"][0]
    assert url == "http://192.168.1.50:11434/api/chat"
    assert (body["model"], body["think"], body["stream"]) == ("gpt-oss:20b", "low", False)
    assert body["format"]["required"] == ["queries"]


def test_suggest_reports_errors_and_missing_setup(A, auth, job, llm):
    conn = A.get_conn()
    conn.execute("INSERT INTO tracks(job_id,artist,title) VALUES(?,'A','T')", (job,))
    conn.commit(); conn.close()
    llm["reply"] = Reply('{"error":"model not found"}', status=404)
    assert "model not found" in auth.post("/api/tracks/1/ai-suggest").get_json()["error"]
    A.set_setting("ollama_url", "")
    assert "Ollama URL" in auth.post("/api/tracks/1/ai-suggest").get_json()["error"]
    assert len(llm["calls"]) == 1


def test_llm_rescues_a_file_the_title_rule_rejected(llm, tick):
    llm["reply"] = Reply('{"choice": 1}')
    rows, got = tick([OTHER, NUMBERED])
    listed = llm["calls"][0][1]["messages"][1]["content"].split("Files:\n")[1].splitlines()
    assert len(listed) == 2
    picked = NUMBERED if "07.flac" in listed[0] else OTHER
    assert got == [(picked["username"], picked["filename"])]
    assert rows[0]["slskd_state"] == "downloading"
    assert rows[0]["slskd_download_filename"] == picked["filename"]


@pytest.mark.parametrize("answer", [0, -1, 99, True, "1", None])
def test_no_or_invalid_choice_downloads_nothing(llm, tick, answer):
    llm["reply"] = Reply(json.dumps({"choice": answer}))
    rows, got = tick([NUMBERED])
    assert got == [] and rows[0]["slskd_state"] == "needs_search"


def test_llm_not_asked_when_the_rules_find_a_file(llm, tick):
    good = _file(r"Artist\Album\07 - Wanted Song.flac")
    _, got = tick([NUMBERED, good])
    assert got == [("peer", good["filename"])] and llm["calls"] == []


def test_llm_not_asked_for_overwrites_or_when_off(A, llm, tick):
    rows, got = tick([NUMBERED], force_overwrite=1)
    assert rows[0]["slskd_state"] == "needs_search"
    A.set_setting("ollama_url", "")
    rows, got = tick([NUMBERED])
    assert rows[1]["slskd_state"] == "needs_search"
    assert got == [] and llm["calls"] == []


def test_unreachable_ollama_is_tried_once_per_tick(A, llm, tick):
    llm["reply"] = A.requests.ConnectionError("host is off")
    rows, got = tick([NUMBERED], n=3)
    assert len(llm["calls"]) == 1 and got == []
    assert [r["slskd_state"] for r in rows] == ["needs_search"] * 3


def test_pick_is_dropped_if_the_user_retried_meanwhile(A, llm, tick, monkeypatch):
    def slow_pick(results, track):
        conn = A.get_conn()
        conn.execute("UPDATE tracks SET slskd_state='pending', custom_search='mine'")
        conn.commit(); conn.close()
        return NUMBERED
    monkeypatch.setattr(A, "_ai_pick_file", slow_pick)
    rows, got = tick([NUMBERED])
    assert got == []
    assert (rows[0]["slskd_state"], rows[0]["custom_search"]) == ("pending", "mine")


def test_shortlist_drops_the_plainly_wrong_and_repeats(A):
    m = A.TrackMeta("Artist", "Album", "Wanted Song", 7, duration=200)
    fast = {**NUMBERED, "username": "fast", "has_slot": True}
    out = A._ai_shortlist([
        NUMBERED, fast,
        _file(r"Artist - Album\cover.jpg"),
        _file(r"Artist - Album\09.flac", length=300),
        _file(r"Artist - Album\07 (live).flac"),
        _file(r"Nobody\Nothing\01.flac"),
    ], m)
    assert out == [fast]
    many = [_file(rf"Artist\Album\{i}.flac") for i in range(50)]
    assert len(A._ai_shortlist(many, m)) == 20


def test_connection_test_checks_the_model_is_installed(A, auth, llm, monkeypatch):
    monkeypatch.setattr(A.requests, "get",
                        lambda url, **k: Reply(body={"models": [{"name": "gpt-oss:20b"}]}))
    assert auth.get("/api/test/ollama").get_json()["ok"] is True
    A.set_setting("ollama_model", "nope")
    r = auth.get("/api/test/ollama").get_json()
    assert r["ok"] is False and "gpt-oss:20b" in r["message"]
    page = auth.get("/settings").get_data(as_text=True)
    assert 'name="ollama_url"' in page and "nthropic" not in page
