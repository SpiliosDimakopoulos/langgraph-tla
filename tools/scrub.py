"""Filter stdin to stdout, removing machine-specific paths from recorded output.

Order matters: the repo root becomes ".", then any home directory becomes "~",
then whatever is left under AppData becomes "<local>".
"""
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _root_patterns(root):
    root = root.rstrip("\\/")
    parts = re.split(r"[\\/]+", root)
    drive, rest = parts[0], parts[1:]
    sep = r"[\\/]+"
    body = sep.join(re.escape(p) for p in rest)
    pats = []
    if re.fullmatch(r"[A-Za-z]:", drive):
        letter = drive[0]
        d = "[" + letter.lower() + letter.upper() + "]"
        pats.append(d + ":" + sep + body)            # C:\x\y and C:/x/y
        pats.append("/" + d + sep + body)            # /c/x/y (Git Bash)
    else:
        pats.append(re.escape(root))
    # a sibling such as <root>-old is not the root
    return [re.compile(p + r"(?![\w.-])", re.IGNORECASE) for p in pats]


HOME_PATTERNS = [
    re.compile(r"[A-Za-z]:[\\/]+Users[\\/]+[^\\/\s\"']+", re.IGNORECASE),
    re.compile(r"/[A-Za-z]/Users/[^/\s\"']+", re.IGNORECASE),
]
LOCAL = re.compile(r"AppData([\\/]+[^\s\"']*)?", re.IGNORECASE)


def scrub(text, root=ROOT):
    for pat in _root_patterns(root):
        text = pat.sub(".", text)
    # the real home first: the patterns stop at a space, a user name may hold one
    home = os.path.expanduser("~")
    if home and home != "~" and len(home) > 3:
        for form in (home, home.replace("\\", "/")):
            text = re.sub(re.escape(form) + r"(?![\w.-])", "~", text)
    for pat in HOME_PATTERNS:
        text = pat.sub("~", text)
    text = LOCAL.sub("<local>", text)
    return text


if __name__ == "__main__":
    sys.stdout.write(scrub(sys.stdin.read()))
