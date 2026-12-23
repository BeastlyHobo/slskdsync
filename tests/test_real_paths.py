"""Navidrome reports made-up, tag-derived paths. A playlist line that isn't a
real file is silently dropped there, so only real files may be written."""
import pytest


@pytest.fixture()
def lib(A, tmp_path, monkeypatch):
    root = tmp_path / "music"
    root.mkdir()
    A.set_setting("library_path", str(root))
    A._fs_index_cache.update(built_at=0.0, files=[], root="")
    monkeypatch.setattr(A, "_sync_navidrome_after_m3u", lambda *a, **k: None)

    class Lib:
        def file(self, rel):
            f = root / rel
            f.parent.mkdir(parents=True, exist_ok=True)
            f.write_bytes(b"x")
            return f

        def resolve(self, stored, artist, title, album):
            A._fs_index_cache["built_at"] = 0.0
            return A._resolve_path(str(root / stored), artist, title, album)

        def index(self, artist, title, path):
            conn = A.get_conn()
            conn.execute("INSERT INTO library_index(artist,title,path) VALUES(?,?,?)", (artist, title, str(path)))
            conn.commit()
            conn.close()

        def m3u(self, *songs):
            conn = A.get_conn()
            jid = conn.execute("INSERT INTO import_jobs(source,source_type,source_url,status,playlist_name)"
                               " VALUES('x','playlist','x','done','P')").lastrowid
            conn.executemany("INSERT INTO playlist_tracks(job_id,artist,title) VALUES(?,?,?)",
                             [(jid, *s) for s in songs])
            conn.commit()
            conn.close()
            A.write_playlist_m3u(jid, "P")
            conn = A.get_conn()
            job = conn.execute("SELECT m3u_have, m3u_total FROM import_jobs").fetchone()
            conn.close()
            p = root / "P.m3u"
            return [ln for ln in p.read_text().splitlines() if ln[0] != "#"] if p.exists() else [], tuple(job)
    x = Lib()
    x.root = root
    return x


def test_cast_album_filed_under_the_composer(lib):
    f = lib.file("Lin-Manuel Miranda/Hamilton/You'll Be Back.flac")
    assert lib.resolve("Various/Hamilton/01-07 - You'll Be Back.flac",
                       "Jonathan Groff", "You'll Be Back", "Hamilton") == f


def test_reprise_and_second_format_do_not_make_it_ambiguous(lib):
    f = lib.file("Ar/Al/07 - Song.flac")
    lib.file("Ar/Al/09 - Song (Reprise).flac")
    lib.file("Ar/Al/07 - Song.mp3")
    assert lib.resolve("Ar/Al/01-07 - Song.flac", "Ar", "Song", "Al") == f


def test_a_real_tie_or_another_artists_song_is_not_guessed(lib):
    lib.file("Ar/One/Song.flac")
    lib.file("Ar/Two/Song.flac")
    lib.file("Someone/Else/Other.flac")
    assert lib.resolve("Ar/Al/01 - Song.flac", "Ar", "Song", "Al") is None
    assert lib.resolve("Zed/Al/01 - Other.flac", "Zed", "Other", "Al") is None


def test_playlist_only_holds_real_files_and_counts_honestly(lib):
    good = lib.file("Ar/Al/Good.flac")
    lib.index("Ar", "Good", good)
    lib.index("Ar", "Ghost", lib.root / "Ar/Al/01-02 - Ghost.flac")
    assert lib.m3u(("Ar", "Good"), ("Ar", "Ghost")) == ([str(good)], (1, 2))


def test_a_real_copy_is_used_when_another_row_has_a_made_up_path(lib):
    lib.index("Ar", "Song", lib.root / "Ar/Al/01-02 - Song.flac")
    real = lib.file("Ar/Other/Song.mp3")
    lib.index("Ar", "Song", real)
    assert lib.m3u(("Ar", "Song"))[0] == [str(real)]


def test_a_made_up_path_never_falls_back_to_another_artists_song(lib):
    lib.index("Ar", "Home", lib.root / "Ar/Al/01-02 - Home.flac")
    lib.file("Someone/Else/Home.flac")
    assert lib.m3u(("Ar", "Home"))[0] == []
