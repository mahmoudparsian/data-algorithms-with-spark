#!/usr/bin/env python3
"""
run_scala.py: build every Scala project of the book (Gradle) and run every
Scala program on Spark 4.3.0, the way a reader runs it: with the scripts in
<project>/run_spark_applications_scripts/ (./gradlew run -PmainClass=...).

The scripts start with `./gradlew clean run`; here `clean` is dropped so a
project is compiled once, not once per program. The "scala" section of
tools/programs.json can replace a script's --args (for example a small
sample instead of a large download) or mark it "requires" (a server):
those are skipped unless --all is given.

usage:
    python tools/run_scala.py                 # all projects
    python tools/run_scala.py chap06 k-mers   # projects/scripts whose path contains a word
    python tools/run_scala.py --build-only    # only compile
    python tools/run_scala.py --all           # include programs that need a server

Needs Java 17+ (JAVA_HOME or java on PATH); Gradle is downloaded by ./gradlew.
Logs of failed runs are written to build/run_logs/.
"""
import argparse
import json
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CONFIG = json.loads((ROOT / "tools" / "programs.json").read_text()).get("scala", {})
LOGS = ROOT / "build" / "run_logs"


def git_files(*patterns):
    out = subprocess.run(["git", "ls-files", *patterns], cwd=ROOT, capture_output=True, text=True, check=True)
    return sorted(out.stdout.split())


def log_failure(name, cmd, proc):
    path = LOGS / (name.replace("/", "__") + ".log")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"$ {cmd}\n--- stdout\n{proc.stdout}\n--- stderr\n{proc.stderr}")


def script_text(script, cfg):
    text = (ROOT / script).read_text().replace("./gradlew clean run", "./gradlew -q run")
    if "args" in cfg:
        text = re.sub(r'"--args=[^"]*"', f'"--args={cfg["args"]}"', text)
    return text


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("words", nargs="*", help="only paths that contain one of these words")
    ap.add_argument("--all", action="store_true", help="also run programs that need a server")
    ap.add_argument("--build-only", action="store_true")
    ap.add_argument("--timeout", type=int, default=900)
    opts = ap.parse_args()

    scripts = git_files("code/*/scala/run_spark_applications_scripts/*.sh",
                        "code/*/*/scala/run_spark_applications_scripts/*.sh")
    unknown = set(CONFIG) - set(scripts)
    if unknown:
        sys.exit(f"tools/programs.json (scala) lists scripts that do not exist: {sorted(unknown)}")
    projects = [str(Path(b).parent) for b in git_files("code/*build.gradle")]
    pick = lambda path: not opts.words or any(w in path for w in opts.words)

    shutil.rmtree(LOGS, ignore_errors=True)
    failed, passed, skipped = [], 0, []
    for project in projects:
        mine = [s for s in scripts if s.startswith(project + "/") and pick(s)]
        if not pick(project) and not mine:
            continue
        start = time.time()
        p = subprocess.run(["./gradlew", "-q", "build"], cwd=ROOT / project, capture_output=True, text=True)
        ok = p.returncode == 0
        print(f"{'ok  ' if ok else 'FAIL'} {time.time() - start:5.0f}s  build        {project}", flush=True)
        if not ok:
            failed.append(project)
            log_failure(project + "/build", "./gradlew build", p)
            continue
        passed += 1
        if opts.build_only:
            continue
        # outputs of earlier runs: programs fail when their output folder exists
        shutil.rmtree(ROOT / project / "data" / "tmp", ignore_errors=True)
        for script in mine:
            cfg = CONFIG.get(script, {})
            if cfg.get("requires") and not opts.all:
                skipped.append((script, cfg["requires"]))
                continue
            start = time.time()
            try:
                p = subprocess.run(["bash", "-c", script_text(script, cfg)], cwd=ROOT / project,
                                   capture_output=True, text=True, timeout=opts.timeout)
                # a program that only prints its usage message did not run
                ok = p.returncode == 0 and not re.search(r"^\s*Usage", p.stdout, re.M | re.I)
            except subprocess.TimeoutExpired as e:
                ok, p = False, subprocess.CompletedProcess(e.cmd, 1, str(e.stdout), f"TIMEOUT {opts.timeout}s")
            print(f"{'ok  ' if ok else 'FAIL'} {time.time() - start:5.0f}s  run          {script}", flush=True)
            if ok:
                passed += 1
            else:
                failed.append(script)
                log_failure(script, script, p)
    for script, why in skipped:
        print(f"skip                {script}  (requires {why})")
    print(f"\n{passed} passed, {len(failed)} failed, {len(skipped)} skipped")
    if failed:
        print(f"logs of failed builds/programs: {LOGS.relative_to(ROOT)}/")
    subprocess.run(["./gradlew", "--stop"], cwd=ROOT / projects[0], capture_output=True)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
