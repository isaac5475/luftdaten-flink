#!/usr/bin/env python3
"""Copy the Claude Code transcripts of this project into ai_logs/sessions/.

    python3 ai_logs/export_sessions.py [~/.claude/projects/-home-mzaydullin-luftdaten-flink]

Every *.jsonl session, its subagent transcripts (<session>/subagents/) and
saved tool outputs (<session>/tool-results/) are copied gzipped, with one
change: every string listed in REDACT_FILE (one per line, kept outside the
repository so the list itself is not published) is replaced by "<redacted>".
Then each main session is rendered to Markdown by render_transcripts.py.
"""
import glob
import gzip
import os
import shutil
import sys

from render_transcripts import render

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.expanduser(sys.argv[1] if len(sys.argv) > 1
                         else "~/.claude/projects/-home-mzaydullin-luftdaten-flink")
DST = os.path.join(HERE, "sessions")

# Used for a third person's account e-mail, present in the harness's session
# metadata (a different Claude login was active on this machine for a while).
REDACT_FILE = os.path.expanduser("~/.claude/ai_logs_redact.txt")
REDACT = sorted((l.strip() for l in open(REDACT_FILE) if l.strip()), key=len, reverse=True) \
    if os.path.exists(REDACT_FILE) else []


def copy(src, dst):
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    with open(src, encoding="utf-8", errors="surrogateescape") as fh:
        text = fh.read()
    for s in REDACT:
        text = text.replace(s, "<redacted>")
    with gzip.open(dst, "wt", encoding="utf-8", errors="surrogateescape", compresslevel=9) as fh:
        fh.write(text)


def main():
    if os.path.isdir(DST):
        shutil.rmtree(DST)
    for path in sorted(glob.glob(os.path.join(SRC, "*.jsonl"))):
        sid = os.path.basename(path)[:-len(".jsonl")]
        out = os.path.join(DST, sid + ".jsonl.gz")
        copy(path, out)
        print(render(out))
        for extra in sorted(glob.glob(os.path.join(SRC, sid, "*", "*"))):
            rel = os.path.relpath(extra, SRC)
            if extra.endswith(".jsonl"):
                copy(extra, os.path.join(DST, rel + ".gz"))
            else:
                os.makedirs(os.path.dirname(os.path.join(DST, rel)), exist_ok=True)
                shutil.copy(extra, os.path.join(DST, rel))
            print(os.path.join(DST, rel))


if __name__ == "__main__":
    main()
