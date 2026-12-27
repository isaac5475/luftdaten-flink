#!/usr/bin/env python3
"""Render Claude Code session transcripts (JSONL) as readable Markdown.

    python3 ai_logs/render_transcripts.py ai_logs/sessions/*.jsonl.gz

Writes <name>.md next to each input. The JSONL files are the unmodified
transcripts Claude Code stored under ~/.claude/projects/ (apart from the
redaction listed in ai_logs/README.md); this rendering is only a reading aid.
It shows the user's messages, Claude's replies and reasoning, every tool call
with its input, and each tool result cut to RESULT_LIMIT characters. Harness
bookkeeping records (API request metadata, mode changes, file-history
snapshots) are left out. The JSONL is the complete record.
"""
import gzip
import json
import os
import sys

RESULT_LIMIT = 3000
INPUT_LIMIT = 6000


def cut(text, limit):
    text = str(text)
    if len(text) <= limit:
        return text
    return text[:limit] + f"\n... [{len(text) - limit:,} more characters in the JSONL]"


def fence(text):
    # A fence longer than any backtick run inside, so the block cannot end early.
    longest, run = 0, 0
    for ch in text:
        run = run + 1 if ch == "`" else 0
        longest = max(longest, run)
    f = "`" * max(3, longest + 1)
    return f"{f}\n{text}\n{f}"


def result_text(content):
    if isinstance(content, str):
        return content
    parts = []
    for b in content or []:
        if b.get("type") == "text":
            parts.append(b.get("text", ""))
        elif b.get("type") == "image":
            parts.append("[image]")
        else:
            parts.append(f"[{b.get('type')}]")
    return "\n".join(parts)


def render(path):
    opener = gzip.open if path.endswith(".gz") else open
    out, first_ts, last_ts = [], None, None
    with opener(path, "rt", encoding="utf-8") as fh:
        for line in fh:
            try:
                d = json.loads(line)
            except ValueError:
                continue
            kind, msg = d.get("type"), d.get("message")
            if kind not in ("user", "assistant") or not isinstance(msg, dict):
                continue
            ts = d.get("timestamp", "")
            first_ts = first_ts or ts
            last_ts = ts or last_ts
            content = msg.get("content")
            if kind == "user":
                if isinstance(content, str):
                    if d.get("isCompactSummary"):
                        out.append(f"\n### Context summary (conversation compacted) — {ts}\n\n"
                                   + fence(content))
                    elif d.get("isMeta"):
                        continue
                    else:
                        out.append(f"\n## User — {ts}\n\n{content}")
                    continue
                for b in content or []:
                    if b.get("type") == "text":
                        out.append(f"\n## User — {ts}\n\n{b.get('text', '')}")
                    elif b.get("type") == "tool_result":
                        tag = " (error)" if b.get("is_error") else ""
                        out.append(f"\n<details><summary>Tool result{tag}</summary>\n\n"
                                   + fence(cut(result_text(b.get("content")), RESULT_LIMIT))
                                   + "\n\n</details>")
                    elif b.get("type") == "image":
                        out.append("\n## User\n\n[image]")
                continue
            for b in content or []:
                t = b.get("type")
                if t == "text" and b.get("text", "").strip():
                    out.append(f"\n## Claude — {ts}\n\n{b['text']}")
                elif t == "thinking" and b.get("thinking", "").strip():
                    out.append("\n<details><summary>Reasoning</summary>\n\n"
                               + b["thinking"] + "\n\n</details>")
                elif t == "tool_use":
                    inp = json.dumps(b.get("input"), indent=1, ensure_ascii=False)
                    out.append(f"\n**Tool call: {b.get('name')}**\n\n" + fence(cut(inp, INPUT_LIMIT)))
    name = os.path.basename(path).split(".")[0]
    head = (f"# Claude Code session {name}\n\n{first_ts} → {last_ts}\n\n"
            f"Rendered from `{os.path.basename(path)}` by render_transcripts.py; "
            f"tool results cut to {RESULT_LIMIT:,} characters.\n")
    target = path[:-len(".jsonl.gz")] if path.endswith(".jsonl.gz") else path[:-len(".jsonl")]
    with open(target + ".md", "w", encoding="utf-8") as fh:
        fh.write(head + "\n".join(out) + "\n")
    return target + ".md"


if __name__ == "__main__":
    for p in sys.argv[1:]:
        print(render(p))
