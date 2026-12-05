#!/usr/bin/env python3
"""
prepare_site.py: collect the pages of the repository into build/docs/, the
input folder of MkDocs (see mkdocs.yml). Only files known to git are copied
(tracked, or new and not ignored: never ignored local files), and not the
old connector jars.

GitHub shows a folder's README.md for a link to the folder (`./chap01/`);
a web site needs the page itself, so such links are rewritten in the
copies: to the folder's README.md, or else to the folder on GitHub. The
pages in the repository are not changed.

usage: python tools/prepare_site.py && mkdocs build --strict
"""
import os
import re
import shutil
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "build" / "docs"
SKIP = ("code/jars/", ".github/", "tools/", "mkdocs.yml", "requirements")
GITHUB = "https://github.com/mahmoudparsian/data-algorithms-with-spark/tree/master/"
LINK = re.compile(r"(\]\()(?!https?:|mailto:|#)([^)\s]+?)(\))")


def fix_folder_links(md, text, published):
    def sub(m):
        target, _, anchor = m.group(2).partition("#")
        path = (ROOT / md).parent / target
        rel = os.path.relpath(path.resolve(), ROOT)
        if path.is_file():
            if rel in published:
                return m.group(0)
            new = GITHUB.replace("/tree/", "/blob/") + rel  # a repository file that is not on the site
        elif not path.is_dir():
            return m.group(0)
        elif rel + "/README.md" in published:
            new = target.rstrip("/") + "/README.md"
        else:
            new = GITHUB + rel
        return m.group(1) + new + ("#" + anchor if anchor else "") + m.group(3)
    return LINK.sub(sub, text)


files = subprocess.run(["git", "ls-files", "--cached", "--others", "--exclude-standard"],
                       cwd=ROOT, capture_output=True, text=True, check=True).stdout.split()
shutil.rmtree(DOCS, ignore_errors=True)
published = {f for f in files if not (f.startswith(SKIP) or f.endswith((".jar", ".gradle", "gradlew", "gradlew.bat")))
             and (ROOT / f).is_file()}
copied = 0
for f in files:
    if f.startswith(SKIP) or f.endswith((".jar", ".gradle", "gradlew", "gradlew.bat")) or not (ROOT / f).is_file():
        continue
    dst = DOCS / f
    dst.parent.mkdir(parents=True, exist_ok=True)
    if f.endswith(".md"):
        dst.write_text(fix_folder_links(f, (ROOT / f).read_text(errors="replace"), published))
    else:
        shutil.copy2(ROOT / f, dst)
    copied += 1
print(f"copied {copied} files into {DOCS.relative_to(ROOT)}")
