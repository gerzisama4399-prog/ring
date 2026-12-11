"""One-time import of stage 1 and 2 Markdown. Nothing is sent to an API."""

import hashlib
import re

from ring_hub_store import DB_NAME, initialize, save_recording
from 记忆分流 import (
    CUE_TIME, DIRECTORIES, RAW_DIRECTORY, ProcessingError, api_config, cue_range, one_line,
    private_indexes, read_paragraphs, recording_entry, recording_metadata, slice_entry,
    text_lines, time_seconds, time_span, unescape_markdown,
)


def section(markdown, title):
    body = markdown.partition(f"\n## {title}\n")[2]
    return re.split(r"(?m)^## ", body, maxsplit=1)[0].strip()


def old_card(markdown, transcript):
    if f"- 原始逐字稿：{one_line(transcript.name)}" not in markdown.splitlines():
        return None
    title = re.search(r"(?m)^# (.+)$", markdown)
    stamps = []
    for line in section(markdown, "录音时间段").splitlines():
        if line.startswith("- "):
            parts = time_span(line[2:])
            if len(parts) == 2 and all(CUE_TIME.fullmatch(value) for value in parts):
                stamps.append(tuple(parts))
    text = section(markdown, "纠错后完整文字") or section(markdown, "本地原段落")
    if title is None or not stamps or not text:
        return None
    facts = [unescape_markdown(line[2:]) for line in section(markdown, "核心事实").splitlines()
             if line.startswith("- ")]
    return unescape_markdown(title[1]), unescape_markdown(text), facts, stamps


def archive_duration(root, transcript, filename):
    if not filename or "/" in filename or filename in (".", ".."):
        return 0
    archive = root / "2_已处理归档"
    original = archive / filename
    suffix = f"_{transcript.name[:15]}{original.suffix}"
    paths = [archive / (original.stem + suffix), original]
    for path in paths:
        if path.is_file() and not path.is_symlink():
            import av
            try:
                with av.open(str(path)) as container:
                    if container.duration:
                        return round(container.duration / av.time_base, 3)
            except (OSError, av.error.FFmpegError):
                pass
    return 0


def legacy_payload(root, memory, transcript, extra_cards=()):
    recording_id = hashlib.sha256(transcript.name.encode()).hexdigest()[:16]
    paragraphs = read_paragraphs(transcript)
    metadata = recording_metadata(transcript, paragraphs, {})
    metadata["duration_sec"] = max(metadata["duration_sec"], archive_duration(root, transcript, metadata["filename"]))
    words = text_lines(root / "本地隐私拦截词.txt")
    key, _, _ = api_config(root)
    if key:
        words.append(key)
    blocked = private_indexes([paragraph.text for paragraph in paragraphs], words)
    risky_ranges = [tuple(time_seconds(time) for time in time_span(paragraphs[i].timestamp)) for i in blocked]
    base = f"{transcript.name[:15]}_{recording_id}"
    candidates = {(item["category"], item["name"]): item["markdown"] for item in extra_cards}
    for category, folder in DIRECTORIES.items():
        for path in (memory / folder).glob(f"{base}_*.md"):
            if not path.is_symlink() and (category, path.name) not in candidates:
                candidates[(category, path.name)] = path.read_text(encoding="utf-8")

    slices = []
    covered = set()
    private_ranges = set()
    for (category, name), markdown in sorted(candidates.items()):
        parsed = old_card(markdown, transcript)
        if parsed is None:
            continue
        title, content, facts, stamps = parsed
        start, end = min(stamp[0] for stamp in stamps), max(stamp[1] for stamp in stamps)
        left, right = time_seconds(start), time_seconds(end)
        if any(left < high and right > low for low, high in risky_ranges):
            category = "private"
        if category == "private":
            private_ranges.update(stamps)
        summary = "；".join(facts[:2]) or " ".join(content.split())[:160]
        tag = "#" + (re.sub(r"[^\w-]", "", title)[:12] or "历史记录")
        piece = re.search(r"_(片段|本地拦截)_(\d+)\.md$", name)
        if piece is None:
            continue
        code = ("s" if piece[1] == "片段" else "p") + piece[2]
        slices.append(slice_entry(
            recording_id, code, category, title, summary, content, tag,
            {"matched": "高", "valuable": "中"}.get(category, "低"),
            start, end, metadata["filename"], words,
        ))
        covered.update(stamps)

    for index in blocked:
        paragraph = paragraphs[index]
        start, end = time_span(paragraph.timestamp)
        if (start, end) not in private_ranges:
            identifier = f"{recording_id}-p{index + 1:03d}"
            if any(item["id"] == identifier for item in slices):
                continue
            slices.append(slice_entry(
                recording_id, f"p{index + 1:03d}", "private", "历史录音隐私隔离",
                "历史逐字稿命中了当前本地隐私规则。", paragraph.text, "#隐私", "低",
                start, end, metadata["filename"], words,
            ))
        covered.add((start, end))

    recording = recording_entry(recording_id, metadata, paragraphs, slices, corrected=False, words=words)
    if slices:
        lines = [(item["start_time"], item["end_time"], item["content"]) for item in slices]
        lines.extend((*time_span(p.timestamp), p.text) for p in paragraphs if tuple(time_span(p.timestamp)) not in covered)
        recording["full_transcript"] = "\n\n".join(
            f"[{cue_range(start, end)}]\n{text}" for start, end, text in sorted(lines)
        )
    return recording, slices


def import_history(root):
    memory = root / "3_个人记忆库"
    database = root / DB_NAME
    initialize(database)
    inserted = slices = skipped = 0
    for folder in (memory / RAW_DIRECTORY, memory):
        for transcript in sorted(folder.glob("*.md")):
            if transcript.is_symlink() or not re.match(r"\d{8}_\d{6}_", transcript.name):
                continue
            try:
                recording, entries = legacy_payload(root, memory, transcript)
            except (OSError, ValueError, ProcessingError):
                skipped += 1
                continue
            if save_recording(database, recording, entries):
                inserted += 1
                slices += len(entries)
    return inserted, slices, skipped
