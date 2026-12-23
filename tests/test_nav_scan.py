"""Navidrome ignores a scan request while it is scanning; ours must wait."""
import pytest


@pytest.fixture()
def nav(A, monkeypatch):
    A.set_setting("navidrome_url", "http://nav")
    A.set_setting("navidrome_user", "u")
    A._nav_scan.update(wanted=False, running=False)

    class Nav:
        busy, calls, threads, on_start = 0, [], [], None
    n = Nav()
    n.calls, n.threads = [], []

    def post(url, data=None, timeout=None):
        n.calls.append(url.rsplit("/", 1)[1])
        if n.calls[-1] == "startScan" and n.on_start:
            n.on_start, hook = None, n.on_start
            hook()
        scanning = n.busy > 0
        n.busy -= 1

        class R:
            def json(self): return {"subsonic-response": {"scanStatus": {"scanning": scanning}}}
        return R()

    class Thread:
        def __init__(self, target, args=(), daemon=None): self.run = lambda: target(*args)
        def start(self): n.threads.append(self.run)
    monkeypatch.setattr(A.requests, "post", post)
    monkeypatch.setattr(A.threading, "Thread", Thread)
    monkeypatch.setattr(A.time, "sleep", lambda s: None)
    yield n
    A._nav_scan.update(wanted=False, running=False)


def test_waits_for_the_running_scan(A, nav):
    nav.busy = 2
    A._navidrome_start_scan()
    nav.threads[0]()
    assert nav.calls == ["getScanStatus"] * 3 + ["startScan"]


def test_requests_while_waiting_share_one_scan(A, nav):
    for _ in range(3):
        A._navidrome_start_scan()
    assert len(nav.threads) == 1
    nav.threads[0]()
    assert nav.calls.count("startScan") == 1


def test_a_request_during_the_scan_gets_its_own(A, nav):
    nav.on_start = A._navidrome_start_scan
    A._navidrome_start_scan()
    nav.threads[0]()
    assert nav.calls.count("startScan") == 2 and len(nav.threads) == 1


def test_an_unreachable_navidrome_does_not_block_later_scans(A, nav, monkeypatch):
    ok = A.requests.post

    def down(*a, **k):
        raise ConnectionError("down")
    monkeypatch.setattr(A.requests, "post", down)
    A._navidrome_start_scan()
    nav.threads[0]()
    monkeypatch.setattr(A.requests, "post", ok)
    A._navidrome_start_scan()
    nav.threads[1]()
    assert nav.calls[-1] == "startScan"
