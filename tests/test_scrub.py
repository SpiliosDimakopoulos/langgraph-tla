import os
import re
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "tools"))
from scrub import scrub  # noqa: E402

LEFTOVER = re.compile(r"[A-Za-z]:[\\/]+Users|/[a-z]/Users|AppData", re.IGNORECASE)


def test_scrub_removes_every_private_form():
    user = "x" + "y"
    sep_b, sep_f = "\\", "/"
    samples = [
        "Q:" + sep_b + "Users" + sep_b + user + sep_b + "AppData" + sep_b + "Local" + sep_b + "t.tla",
        "q:" + sep_f + "Users" + sep_f + user + sep_f + "proj" + sep_f + "a.tla",
        "/q/Users/" + user + "/AppData/Local/Temp/b",
        "jar:file:/Q:/Users/" + user + "/tools/tla2tools.jar!/tla2sany/StandardModules/TLC.tla",
        "file:///q:/Users/" + user + "/x",
    ]
    for s in samples:
        out = scrub(s, root="R:" + sep_b + "nowhere")
        assert not LEFTOVER.search(out), (s, out)


def test_scrub_rewrites_repo_root():
    root = "Q:" + "\\" + "work" + "\\" + "proj"
    out = scrub("Parsing file Q:/work/proj/spec/M.tla and q:\\work\\proj\\x", root=root)
    assert "work" not in out and "./spec/M.tla" in out


def test_scrub_leaves_a_sibling_of_the_root():
    root = "Q:" + "\\" + "work" + "\\" + "proj"
    assert scrub("Q:/work/proj-old/x", root=root) == "Q:/work/proj-old/x"


def test_scrub_home_with_a_space(monkeypatch):
    home = "Q:" + "\\" + "Users" + "\\" + "x y"
    monkeypatch.setattr(os.path, "expanduser", lambda _: home)
    for path in (home, home.replace("\\", "/")):
        assert scrub(path + "/t", root="R:" + "\\" + "nowhere") == "~/t"


def test_scrub_home_that_starts_another_name(monkeypatch):
    monkeypatch.setattr(os.path, "expanduser", lambda _: "Q:/Users/xy")
    assert scrub("Q:/Users/xyz/t", root="R:/nowhere") == "~/t"
