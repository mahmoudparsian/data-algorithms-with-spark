#!/usr/bin/env python3
"""
run_programs.py: run every Python program of the book on Spark 4.3.0 and
report which ones fail.

A program is run the way a reader runs it:
  * with its shell launcher (prog.sh next to prog.py) when there is one,
  * otherwise with `spark-submit prog.py`,
from the program's own folder. tools/programs.json adds what a program
needs: command-line "args", "env" overrides for launchers (for example a
small sample instead of a large download), "packages" for spark-submit, or
"clean" output paths to delete before a run (programs that write to a fixed
path fail when it exists), or "requires" for programs that need a server
(MongoDB, MySQL, ...): those are skipped unless --all is given.

usage:
    python tools/run_programs.py                  # all programs
    python tools/run_programs.py chap06 Top-N     # programs whose path contains a word
    python tools/run_programs.py --all            # include programs that need servers
    python tools/run_programs.py --list           # show how each program is run

Spark: $SPARK_HOME/bin/spark-submit, else spark-submit on PATH (pip install pyspark).
Logs of failed runs are written to build/run_logs/.
"""
import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CONFIG = json.loads((ROOT / "tools" / "programs.json").read_text())["python"]
LOGS = ROOT / "build" / "run_logs"


def spark_home():
    """$SPARK_HOME, else the folder of the pip-installed pyspark package."""
    home = os.environ.get("SPARK_HOME")
    if home:
        return home
    try:
        import pyspark
    except ImportError:
        sys.exit("Spark not found: set SPARK_HOME or `pip install -r requirements.txt`")
    return str(Path(pyspark.__file__).parent)  # contains bin/spark-submit and jars/


def programs():
    out = subprocess.run(["git", "ls-files", "code"], cwd=ROOT, capture_output=True, text=True, check=True).stdout
    return sorted(p for p in out.split() if p.endswith(".py") and "/scala/" not in p)


def command(program, cfg, home):
    prog = ROOT / program
    launcher = prog.with_suffix(".sh")
    submit = [f"{home}/bin/spark-submit", "--master", "local[2]", "--conf", "spark.ui.enabled=false"]
    if cfg.get("packages"):
        submit += ["--packages", ",".join(cfg["packages"])]
    if launcher.exists() and "args" not in cfg:
        return ["bash", launcher.name], "launcher"
    return submit + [prog.name] + [str(a) for a in cfg.get("args", [])], "spark-submit"


def run(program, home, timeout):
    cfg = CONFIG.get(program, {})
    cmd, how = command(program, cfg, home)
    env = dict(os.environ, SPARK_HOME=home, PYTHONHASHSEED="0", **cfg.get("env", {}))
    for path in cfg.get("clean", []):  # fixed output paths: a second run would fail
        shutil.rmtree(path, ignore_errors=True)
    start = time.time()
    try:
        p = subprocess.run(cmd, cwd=(ROOT / program).parent, capture_output=True, text=True,
                           env=env, timeout=timeout)
        # a program that only prints its usage message did not run
        ok = p.returncode == 0 and not re.search(r"^\s*Usage", p.stdout, re.M | re.I)
        log = f"$ {' '.join(cmd)}\n--- stdout\n{p.stdout}\n--- stderr\n{p.stderr}"
    except subprocess.TimeoutExpired:
        ok, log = False, f"$ {' '.join(cmd)}\nTIMEOUT after {timeout}s"
    if not ok:
        path = LOGS / (program.replace("/", "__") + ".log")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(log)
    return program, how, ok, time.time() - start


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("words", nargs="*", help="only programs whose path contains one of these words")
    ap.add_argument("--all", action="store_true", help="also run programs that need a server")
    ap.add_argument("--list", action="store_true", help="only show how each program is run")
    ap.add_argument("--jobs", type=int, default=4)
    ap.add_argument("--timeout", type=int, default=900)
    opts = ap.parse_args()

    unknown = set(CONFIG) - set(programs())
    if unknown:
        sys.exit(f"tools/programs.json lists programs that do not exist: {sorted(unknown)}")
    selected = [p for p in programs() if not opts.words or any(w in p for w in opts.words)]
    skipped = [p for p in selected if CONFIG.get(p, {}).get("requires") and not opts.all]
    todo = [p for p in selected if p not in skipped]
    home = spark_home()

    if opts.list:
        for p in selected:
            cfg = CONFIG.get(p, {})
            note = f"SKIP (requires {cfg['requires']})" if p in skipped else " ".join(command(p, cfg, home)[0][-3:])
            print(f"{p:80} {note}")
        return

    shutil.rmtree(LOGS, ignore_errors=True)
    shutil.rmtree(ROOT / "build" / "out", ignore_errors=True)  # outputs of programs that write files
    failed = []
    # programs that write to a fixed path run one at a time (they may share the path)
    # and so do programs that download --packages (a shared download cache)
    def downloads(p):
        launcher = (ROOT / p).with_suffix(".sh")
        return CONFIG.get(p, {}).get("packages") or (launcher.exists() and "--packages" in launcher.read_text())
    serial = [p for p in todo if CONFIG.get(p, {}).get("clean") or downloads(p)]
    parallel = [p for p in todo if p not in serial]
    with ThreadPoolExecutor(max_workers=opts.jobs) as pool:
        results = list(pool.map(lambda p: run(p, home, opts.timeout), parallel))
    results += [run(p, home, opts.timeout) for p in serial]
    for program, how, ok, secs in sorted(results):
        print(f"{'ok  ' if ok else 'FAIL'} {secs:5.0f}s  {how:12} {program}", flush=True)
        if not ok:
            failed.append(program)
    for p in skipped:
        print(f"skip         {'':12} {p}  (requires {CONFIG[p]['requires']})")
    print(f"\n{len(todo) - len(failed)} passed, {len(failed)} failed, {len(skipped)} skipped "
          f"(Spark: {home})")
    if failed:
        print(f"logs of failed programs: {LOGS.relative_to(ROOT)}/")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
