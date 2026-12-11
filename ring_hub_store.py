"""SQLite storage for local recordings, eligible slices and usage receipts."""

import json
import os
import sqlite3
from contextlib import closing, contextmanager
from datetime import datetime
from pathlib import Path


DB_NAME = "ring_hub.db"
SHARED_CATEGORIES = ("已匹配任务", "高价值待建档")
DISPATCH_TARGETS = ("Codex", "Webhook助理")
DELIVERY_MODES = ("直接交付成品", "复杂任务·先出拆解草案")
MIGRATION_COLUMNS = {
    "slices": {"importance_reason": "TEXT NOT NULL DEFAULT ''", "skip_reason": "TEXT NOT NULL DEFAULT ''"},
    "slice_dispatches": {
        "task_title": "TEXT NOT NULL DEFAULT ''", "slice_ids_json": "TEXT NOT NULL DEFAULT '[]'",
        "delivery_mode": "TEXT NOT NULL DEFAULT '直接交付成品'",
        "use_web_search": "INTEGER NOT NULL DEFAULT 0 CHECK (use_web_search IN (0, 1))",
        "progress_note": "TEXT NOT NULL DEFAULT ''",
        "thread_kind": "TEXT NOT NULL DEFAULT 'execution' CHECK (thread_kind IN ('execution', 'brainstorm'))",
        "arc_origin": "TEXT NOT NULL DEFAULT ''",
        "arc_shift": "TEXT NOT NULL DEFAULT ''",
        "arc_insight": "TEXT NOT NULL DEFAULT ''",
        "angles_json": "TEXT NOT NULL DEFAULT '[]'",
        "awaiting_selection": "INTEGER NOT NULL DEFAULT 0 CHECK (awaiting_selection IN (0, 1))",
    },
}
SCHEMA = """
CREATE TABLE IF NOT EXISTS recordings (
    id TEXT PRIMARY KEY NOT NULL,
    filename TEXT NOT NULL,
    recorded_at TEXT NOT NULL,
    duration_sec REAL NOT NULL CHECK (duration_sec >= 0),
    summary TEXT NOT NULL,
    full_transcript TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS slices (
    id TEXT PRIMARY KEY NOT NULL,
    recording_id TEXT NOT NULL REFERENCES recordings(id),
    title TEXT NOT NULL,
    summary TEXT NOT NULL,
    content TEXT NOT NULL,
    category TEXT NOT NULL CHECK (category IN ('已匹配任务', '高价值待建档', '无效闲聊', '隐私隔离')),
    topic_tag TEXT NOT NULL,
    importance TEXT NOT NULL CHECK (importance IN ('高', '中', '低')),
    start_time TEXT NOT NULL,
    end_time TEXT NOT NULL,
    in_mcp INTEGER NOT NULL CHECK (in_mcp IN (0, 1)),
    CHECK (in_mcp = 0 OR category IN ('已匹配任务', '高价值待建档'))
);
CREATE TABLE IF NOT EXISTS usage_ledger (
    id INTEGER PRIMARY KEY,
    slice_id TEXT NOT NULL REFERENCES slices(id),
    ai_name TEXT NOT NULL,
    channel TEXT NOT NULL CHECK (channel IN ('MCP自动', '手动一键销账')),
    used_at TEXT NOT NULL,
    absorption_summary TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('已核验吸收', '已标记使用')),
    UNIQUE (slice_id, ai_name, channel, absorption_summary)
);
CREATE TABLE IF NOT EXISTS slice_dispatches (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    slice_id TEXT NOT NULL REFERENCES slices(id),
    target_ai TEXT NOT NULL,
    trigger_mode TEXT NOT NULL CHECK (trigger_mode IN ('自动分派', '手动派发')),
    status TEXT NOT NULL CHECK (status IN ('待派发', '执行中', '已完成', '失败', '无需派发')),
    task_prompt TEXT NOT NULL DEFAULT '',
    session_id TEXT NOT NULL DEFAULT '',
    result_summary TEXT NOT NULL DEFAULT '',
    output_path TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS slices_recording_id ON slices(recording_id);
CREATE INDEX IF NOT EXISTS slice_dispatches_slice_id ON slice_dispatches(slice_id);
CREATE TABLE IF NOT EXISTS persona_proposals (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    topic_tag TEXT NOT NULL,
    focus_line TEXT NOT NULL,
    reason TEXT NOT NULL,
    recording_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('pending', 'accepted', 'dismissed')) DEFAULT 'pending',
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS persona_proposals_recording_id ON persona_proposals(recording_id);
"""


@contextmanager
def database(path, *, readonly=False):
    mode = "ro" if readonly else "rw"
    uri = f"{Path(path).resolve().as_uri()}?mode={mode}"
    with closing(sqlite3.connect(uri, uri=True, timeout=10)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys = ON")
        yield db


def initialize(path):
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        pass
    else:
        os.close(fd)
    with database(path) as db:
        db.executescript(SCHEMA)
        with db:
            db.execute("BEGIN IMMEDIATE")
            for table, additions in MIGRATION_COLUMNS.items():
                existing = {row["name"] for row in db.execute(f"PRAGMA table_info({table})")}
                for column, definition in additions.items():
                    if column not in existing:
                        db.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")


def _set_dispatch_metadata(db, identifier, dispatch, words):
    from 记忆分流 import private_indexes
    kind = dispatch.get("thread_kind", "execution")
    angles = dispatch.get("angles", []) if kind == "brainstorm" else []
    if (kind not in ("execution", "brainstorm") or not isinstance(angles, list)
            or (kind == "brainstorm" and (dispatch["target_ai"] != "Codex" or not 2 <= len(angles) <= 3))):
        raise ValueError("议题类型或碰撞角度无效。")
    labels, directions = set(), set()
    for angle in angles:
        if (not isinstance(angle, dict) or not isinstance(angle.get("label"), str)
                or not 1 <= len(angle["label"].strip()) <= 22 or angle["label"] in labels
                or not isinstance(angle.get("prompt"), str) or not angle["prompt"].strip() or angle["prompt"] in directions):
            raise ValueError("碰撞角度需包含不同的简短标签与具体推演指令。")
        labels.add(angle["label"])
        directions.add(angle["prompt"])
    arcs = [dispatch.get(key, "") for key in ("arc_origin", "arc_shift", "arc_insight")]
    if any(not isinstance(value, str) for value in arcs) or private_indexes(arcs + [json.dumps(angles, ensure_ascii=False)], words):
        raise ValueError("议题脉络包含隐私内容或格式无效。")
    db.execute("""UPDATE slice_dispatches SET task_title=?,slice_ids_json=?,delivery_mode=?,use_web_search=?,
               thread_kind=?,arc_origin=?,arc_shift=?,arc_insight=?,angles_json=?,awaiting_selection=? WHERE id=?""",
               (dispatch["task_title"], json.dumps(dispatch["slice_ids"], ensure_ascii=False), dispatch["delivery_mode"],
                int(dispatch["use_web_search"]), kind, arcs[0][:40], arcs[1][:50], arcs[2][:60],
                json.dumps(angles, ensure_ascii=False), int(kind == "brainstorm"), identifier))


def _save_persona_proposals(db, path, recording_id, proposals, dispatches):
    if not proposals:
        return
    from 记忆分流 import privacy_words, read_task_list, _dispatch_overrides, validate_focus_proposals
    root = Path(path).resolve().parent
    tasks = [task for task in dispatches.values() if isinstance(task, dict)]
    existing = [row[0] for row in db.execute("SELECT topic_tag FROM persona_proposals WHERE status IN ('pending','accepted')")]
    excluded = _dispatch_overrides(root).get("dismissed_topics", [])
    if not isinstance(excluded, list) or any(not isinstance(topic, str) for topic in excluded):
        raise ValueError("dismissed_topics 配置无效。")
    # Recheck current configuration under the write transaction, including dismissals made during the cloud call.
    proposals = validate_focus_proposals(proposals, tasks, privacy_words(root),
                                        focus_tasks=read_task_list(root), dismissed_topics=excluded + existing)
    now = datetime.now().astimezone().isoformat(timespec="seconds")
    db.executemany("""INSERT INTO persona_proposals(topic_tag,focus_line,reason,recording_id,created_at)
                   VALUES (:topic_tag,:focus_line,:reason,:recording_id,:created_at)""",
                   [{**proposal, "recording_id": recording_id, "created_at": now} for proposal in proposals])


def _insert_analysis_dispatches(db, path, recording, slices, dispatches):
    if dispatches:
        for item in slices:
            dispatch = dispatches.get(item["id"])
            if dispatch and item["in_mcp"] == 1 and item["category"] in SHARED_CATEGORIES:
                if isinstance(dispatch, dict):
                    members = dispatch["slice_ids"]
                    eligible = {s["id"] for s in slices if s["in_mcp"] == 1 and s["category"] in SHARED_CATEGORIES
                                and s["importance"] != "低" and not s["skip_reason"]}
                    if (not members or len(set(members)) != len(members) or item["id"] not in members
                            or not set(members) <= eligible or dispatch["target_ai"] not in DISPATCH_TARGETS):
                        raise ValueError("联合工单包含未获准派发的切片。")
                    from 记忆分流 import privacy_words, private_indexes
                    words = privacy_words(Path(path).resolve().parent)
                    protected = [recording["filename"], dispatch["task_title"], dispatch["task_prompt"]]
                    if any(not isinstance(text, str) or not text.strip() for text in protected):
                        raise ValueError("联合工单缺少任务标题或指令。")
                    for member in slices:
                        if member["id"] in members:
                            protected.extend(member[key] for key in ("title", "summary", "content", "topic_tag"))
                    if private_indexes(protected, words):
                        raise ValueError("联合工单包含本地隐私内容。")
                    if dispatch["delivery_mode"] not in DELIVERY_MODES or type(dispatch["use_web_search"]) is not bool:
                        raise ValueError("联合工单交付配置无效。")
                    identifier = _insert_dispatch(db, item["id"], dispatch["target_ai"], "自动分派", "待派发", dispatch["task_prompt"])
                    _set_dispatch_metadata(db, identifier, dispatch, words)
                else:
                    target, prompt = dispatch
                    _insert_dispatch(db, item["id"], target, "自动分派", "待派发", prompt)


def save_recording(path, recording, slices, *, dispatches=None, persona_proposals=None):
    """Commit a recording, its slices and privacy-checked dispatches in one transaction."""
    slices = [{"importance_reason": "", "skip_reason": "", **item} for item in slices]
    with database(path) as db, db:
        cursor = db.execute("""
            INSERT INTO recordings (id, filename, recorded_at, duration_sec, summary, full_transcript)
            VALUES (:id, :filename, :recorded_at, :duration_sec, :summary, :full_transcript)
            ON CONFLICT(id) DO NOTHING
        """, recording)
        if not cursor.rowcount:
            return False
        db.executemany("""
            INSERT INTO slices (
                id, recording_id, title, summary, content, category, topic_tag,
                importance, start_time, end_time, in_mcp, importance_reason, skip_reason
            ) VALUES (
                :id, :recording_id, :title, :summary, :content, :category, :topic_tag,
                :importance, :start_time, :end_time, :in_mcp, :importance_reason, :skip_reason
            )
        """, slices)
        _insert_analysis_dispatches(db, path, recording, slices, dispatches or {})
        _save_persona_proposals(db, path, recording["id"], persona_proposals or [], dispatches or {})
    return True


def delete_recording(path, recording_id):
    """Delete a recording and its dependents in one transaction."""
    with database(path) as db, db:
        db.execute("BEGIN IMMEDIATE")
        if db.execute("SELECT 1 FROM sqlite_master WHERE name='persona_proposals'").fetchone():
            db.execute("DELETE FROM persona_proposals WHERE recording_id=?", (recording_id,))
        # The web console can delete from an existing database before startup migration.
        if db.execute("""
            SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'slice_dispatches'
        """).fetchone():
            db.execute("""
                DELETE FROM slice_dispatches
                WHERE slice_id IN (SELECT id FROM slices WHERE recording_id = ?)
            """, (recording_id,))
        db.execute("""
            DELETE FROM usage_ledger
            WHERE slice_id IN (SELECT id FROM slices WHERE recording_id = ?)
        """, (recording_id,))
        db.execute("DELETE FROM slices WHERE recording_id = ?", (recording_id,))
        result = db.execute("DELETE FROM recordings WHERE id = ?", (recording_id,))
        return bool(result.rowcount)


def _insert_dispatch(db, slice_id, target_ai, trigger_mode, status, task_prompt):
    cancelled = status == "已取消"
    if status == "已取消":
        status = "失败"
    now = datetime.now().astimezone().isoformat(timespec="seconds")
    cursor = db.execute("""
        INSERT INTO slice_dispatches (
            slice_id, target_ai, trigger_mode, status, task_prompt, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?)
    """, (slice_id, target_ai, trigger_mode, status, task_prompt, now, now))
    if cancelled:
        db.execute("UPDATE slice_dispatches SET result_summary = '已由用户手动停止。' WHERE id = ?", (cursor.lastrowid,))
    return cursor.lastrowid


def create_dispatch(path, slice_id, target_ai, trigger_mode, *, status="待派发", task_prompt=""):
    """Create a dispatch and return its ID."""
    with database(path) as db, db:
        return _insert_dispatch(db, slice_id, target_ai, trigger_mode, status, task_prompt)


def update_dispatch_status(path, dispatch_id, status, *, session_id=None,
                           result_summary=None, output_path=None):
    """Update a dispatch, preserving receipt fields passed as None. Return whether it exists."""
    now = datetime.now().astimezone().isoformat(timespec="seconds")
    if status == "已取消":
        status, result_summary = "失败", "已由用户手动停止。"
    with database(path) as db, db:
        cursor = db.execute("""
            UPDATE slice_dispatches
            SET status = ?, session_id = COALESCE(?, session_id),
                result_summary = COALESCE(?, result_summary), output_path = COALESCE(?, output_path),
                updated_at = ?
            WHERE id = ?
        """, (status, session_id, result_summary, output_path, now, dispatch_id))
        return bool(cursor.rowcount)


def list_dispatches(path, slice_id=None):
    """List dispatches by descending ID, optionally for a single slice."""
    sql = "SELECT * FROM slice_dispatches"
    params = ()
    if slice_id is not None:
        sql += " WHERE slice_id = ?"
        params = (slice_id,)
    with database(path, readonly=True) as db:
        return [dict(row) for row in db.execute(sql + " ORDER BY id DESC", params)]


def latest_dispatches(db, recording_id=None):
    rows = recording_dispatches(db, recording_id)
    result = {}
    for row in reversed(rows):
        for identifier in row["slice_ids"]:
            result[identifier] = row
    return result


def dispatch_slice_ids(dispatch):
    ids = json.loads(dispatch.get("slice_ids_json", "[]"))
    if not isinstance(ids, list) or any(not isinstance(value, str) or not value for value in ids):
        raise ValueError("工单关联切片列表无效。")
    if not ids:
        ids = [dispatch["slice_id"]]
    if dispatch["slice_id"] not in ids or len(set(ids)) != len(ids):
        raise ValueError("工单主切片或关联切片无效。")
    return ids


def recording_dispatches(db, recording_id=None):
    sql = "SELECT d.* FROM slice_dispatches d JOIN slices s ON s.id=d.slice_id"
    params = ()
    if recording_id is not None:
        sql += " WHERE s.recording_id=?"
        params = (recording_id,)
    return [{**dict(row), "slice_ids": dispatch_slice_ids(dict(row))}
            for row in db.execute(sql + " ORDER BY d.id DESC", params)]


def cancel_dispatch(path, dispatch_id):
    with database(path) as db, db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT * FROM slice_dispatches WHERE id=?", (dispatch_id,)).fetchone()
        if row is None:
            raise LookupError("找不到这个派单记录。")
        if row["status"] in ("待派发", "执行中"):
            db.execute("""UPDATE slice_dispatches SET status='失败', result_summary='已由用户手动停止。',
                       progress_note='已停止', updated_at=? WHERE id=?""",
                       (datetime.now().astimezone().isoformat(timespec="seconds"), dispatch_id))
        return dict(db.execute("SELECT * FROM slice_dispatches WHERE id=?", (dispatch_id,)).fetchone())


def update_dispatch_progress(path, dispatch_id, note):
    with database(path) as db, db:
        db.execute("UPDATE slice_dispatches SET progress_note=? WHERE id=? AND status='执行中'", (note, dispatch_id))


def get_dispatch(path, dispatch_id):
    with database(path, readonly=True) as db:
        row = db.execute("SELECT * FROM slice_dispatches WHERE id = ?", (dispatch_id,)).fetchone()
        return dict(row) if row is not None else None


def replace_dispatch_session(path, dispatch_id, previous, session_id):
    with database(path) as db, db:
        result = db.execute("""
            UPDATE slice_dispatches SET session_id = ?
            WHERE id = ? AND session_id = ? AND status = '已完成'
        """, (session_id, dispatch_id, previous))
        return bool(result.rowcount)


def claim_dispatch(path, auto_dispatch):
    with database(path) as db, db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("""
            SELECT d.* FROM slice_dispatches d JOIN slices s ON s.id = d.slice_id
            WHERE d.status = '待派发' AND d.awaiting_selection = 0 AND (? OR d.trigger_mode = '手动派发')
            ORDER BY (d.trigger_mode = '手动派发') DESC,
                     CASE s.importance WHEN '高' THEN 0 WHEN '中' THEN 1 ELSE 2 END, d.id ASC LIMIT 1
        """, (auto_dispatch,)).fetchone()
        if row is None:
            return None
        db.execute("UPDATE slice_dispatches SET status = '执行中', updated_at = ? WHERE id = ?",
                   (datetime.now().astimezone().isoformat(timespec="seconds"), row["id"]))
        return {**dict(row), "status": "执行中"}


def fail_interrupted_dispatches(path):
    with database(path) as db, db:
        db.execute("""
            UPDATE slice_dispatches SET status = '失败', result_summary = ?, updated_at = ?
            WHERE status = '执行中'
        """, ("上次后台执行中断，请检查已有产物或会话后再手动派发。",
              datetime.now().astimezone().isoformat(timespec="seconds")))


SHARED_FIELDS = """
    SELECT s.id AS slice_id, s.title, s.summary, s.content, s.importance, s.category,
           s.importance_reason, s.skip_reason,
           s.topic_tag, s.recording_id, r.filename AS recording_filename, r.recorded_at,
           s.start_time, s.end_time
    FROM slices AS s
    JOIN recordings AS r ON r.id = s.recording_id
    WHERE s.in_mcp = 1 AND s.category IN ('已匹配任务', '高价值待建档')
"""


def queue_manual_dispatch(path, slice_id, target, note, check_safety):
    with database(path) as db, db:
        db.execute("BEGIN IMMEDIATE")
        if db.execute("SELECT 1 FROM slices WHERE id = ?", (slice_id,)).fetchone() is None:
            raise LookupError("找不到这个切片。")
        row = db.execute(SHARED_FIELDS + " AND s.id = ?", (slice_id,)).fetchone()
        if row is None:
            raise ValueError("此切片当前未获准共享，无法派发。")
        related = [task for task in recording_dispatches(db) if slice_id in task["slice_ids"]]
        if any(task["status"] == "执行中" for task in related):
            raise ValueError("这个切片正在执行，请等待本次任务结束。")
        if related and related[0].get("awaiting_selection"):
            raise ValueError("此议题已备好原话，请先选择碰撞切入角度。")
        suggested = db.execute("""
            SELECT task_prompt FROM slice_dispatches WHERE slice_id = ? AND trigger_mode = '自动分派'
            ORDER BY id DESC LIMIT 1
        """, (slice_id,)).fetchone()
        target = target or (related[0]["target_ai"] if related else "Codex")
        if target not in DISPATCH_TARGETS:
            raise ValueError("请选择 Codex 或 Webhook助理。")
        prompt = (suggested["task_prompt"] if suggested else "") or "根据该切片推进其中明确提出的待办事项。"
        if note:
            prompt += "\n用户补充说明：" + note
        check_safety(dict(row), prompt)
        joint = next((task for task in related if len(task["slice_ids"]) > 1 or task.get("thread_kind") == "brainstorm"), None)
        if joint:
            prompt = joint["task_prompt"] + ("\n用户补充说明：" + note if note else "")
            for identifier in joint["slice_ids"]:
                member = db.execute(SHARED_FIELDS + " AND s.id=?", (identifier,)).fetchone()
                if member is None:
                    raise ValueError("联合工单中有切片已收回共享，不能重新派发。")
                check_safety(dict(member), prompt)
        db.execute("""
            UPDATE slice_dispatches SET status = '无需派发', result_summary = ?, updated_at = ?
            WHERE slice_id = ? AND status = '待派发'
        """, ("已由用户手动派发替代。", datetime.now().astimezone().isoformat(timespec="seconds"), slice_id))
        for task in related:
            if task["status"] == "待派发":
                db.execute("UPDATE slice_dispatches SET status='无需派发',result_summary='已由用户手动派发替代。' WHERE id=?", (task["id"],))
        identifier = _insert_dispatch(db, joint["slice_id"] if joint else slice_id, target, "手动派发", "待派发", prompt)
        if joint:
            db.execute("""UPDATE slice_dispatches SET task_title=?,slice_ids_json=?,delivery_mode=?,use_web_search=? WHERE id=?""",
                       (joint["task_title"],joint["slice_ids_json"],joint["delivery_mode"],joint["use_web_search"],identifier))
            db.execute("""UPDATE slice_dispatches SET thread_kind=?,arc_origin=?,arc_shift=?,arc_insight=?,angles_json=? WHERE id=?""",
                       (joint["thread_kind"], joint["arc_origin"], joint["arc_shift"], joint["arc_insight"], joint["angles_json"], identifier))
        return identifier


def select_dispatch_angle(path, dispatch_id, angle_index, check_safety, *, custom_thought=""):
    """Atomically release one prepared brainstorm after an explicit user choice."""
    with database(path) as db, db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT * FROM slice_dispatches WHERE id=?", (dispatch_id,)).fetchone()
        if row is None:
            raise LookupError("找不到这张议题卡。")
        task = dict(row)
        if task["thread_kind"] != "brainstorm" or task["status"] != "待派发" or task["awaiting_selection"] != 1:
            raise ValueError("此议题当前不在等待选向状态。")
        angles = json.loads(task["angles_json"])
        if (not isinstance(angles, list) or not 2 <= len(angles) <= 3
                or any(not isinstance(angle, dict) or not isinstance(angle.get("label"), str)
                       or not isinstance(angle.get("prompt"), str) for angle in angles)):
            raise ValueError("碰撞角度数据无效，请重新提炼。")
        if not isinstance(custom_thought, str) or len(custom_thought) > 2000 or "\x00" in custom_thought:
            raise ValueError("补充念头请控制在2000字以内。")
        custom_thought = custom_thought.strip()
        if angle_index is not None and (type(angle_index) is not int or not 0 <= angle_index < len(angles)):
            raise ValueError("请选择有效的碰撞角度。")
        if angle_index is None and not custom_thought:
            raise ValueError("请选择碰撞角度或补充一句真实念头。")
        prompt = task["task_prompt"]
        if angle_index is not None:
            angle = angles[angle_index]
            prompt += "\n用户选定碰撞角度：" + angle["label"] + "\n" + angle["prompt"]
        if custom_thought:
            prompt += "\n用户补充的真实念头：" + custom_thought
        for identifier in dispatch_slice_ids(task):
            member = db.execute(SHARED_FIELDS + " AND s.id=?", (identifier,)).fetchone()
            if member is None:
                raise ValueError("关联原话已收回共享，请重新提炼。")
            metadata = [task[key] for key in ("task_title", "arc_origin", "arc_shift", "arc_insight", "angles_json")]
            check_safety(dict(member), "\n".join([prompt, *metadata]))
        db.execute("""UPDATE slice_dispatches SET awaiting_selection=0,trigger_mode='手动派发',status='待派发',task_prompt=?,updated_at=?
                   WHERE id=?""", (prompt, datetime.now().astimezone().isoformat(timespec="seconds"), dispatch_id))
        return dispatch_id


def replace_recording_analysis(path, recording_id, original_slices, grades, dispatches, proposals):
    """Commit reanalysis only if its source snapshot is unchanged and no task is running."""
    with database(path) as db, db:
        db.execute("BEGIN IMMEDIATE")
        current = [dict(row) for row in db.execute("SELECT * FROM slices WHERE recording_id=? ORDER BY id", (recording_id,))]
        if current != sorted(original_slices, key=lambda item: item["id"]):
            raise ValueError("录音切片已变化，请重新提炼。")
        if db.execute("""SELECT 1 FROM slice_dispatches d JOIN slices s ON s.id=d.slice_id
                         WHERE s.recording_id=? AND d.status='执行中'""", (recording_id,)).fetchone():
            raise ValueError("本场仍有任务执行中，请稍后重新提炼。")
        recording = db.execute("SELECT * FROM recordings WHERE id=?", (recording_id,)).fetchone()
        if recording is None:
            raise LookupError("找不到这条录音。")
        history = recording_dispatches(db, recording_id)
        completed = {identifier for task in history if task["status"] == "已完成" for identifier in task["slice_ids"]}
        manual = {identifier for task in history if task["trigger_mode"] == "手动派发" and task["status"] == "待派发"
                  for identifier in task["slice_ids"]}
        dispatches = {anchor: task for anchor, task in dispatches.items()
                      if not set(task["slice_ids"]) & manual
                      and not (set(task["slice_ids"]) & completed and task.get("thread_kind", "execution") == "execution")}
        by_id = {item["slice_id"]: item for item in grades}
        for item in current:
            if item["id"] in by_id:
                item.update({key: by_id[item["id"]][key] for key in ("importance", "importance_reason", "skip_reason")})
                db.execute("UPDATE slices SET importance=:importance,importance_reason=:importance_reason,skip_reason=:skip_reason WHERE id=:id", item)
        db.execute("""UPDATE slice_dispatches SET status='无需派发',awaiting_selection=0,
                   result_summary='已由本场重新提炼的议题卡替代。',updated_at=?
                   WHERE trigger_mode='自动分派' AND status='待派发'
                   AND slice_id IN (SELECT id FROM slices WHERE recording_id=?)""",
                   (datetime.now().astimezone().isoformat(timespec="seconds"), recording_id))
        db.execute("DELETE FROM persona_proposals WHERE recording_id=? AND status='pending'", (recording_id,))
        # Use the same safety gate for first ingest and reanalysis; failures roll back every change.
        _insert_analysis_dispatches(db, path, dict(recording), current, dispatches)
        _save_persona_proposals(db, path, recording_id, proposals, dispatches)
        return dispatches


def shared_page(path, is_safe, *, unused=False, category=None, keyword=None,
                slice_id=None, slice_ids=None, limit=50, offset=0, include_content=False):
    sql = SHARED_FIELDS
    params = []
    for value, clause in (
        (category, " AND s.category = ?"),
        (slice_id, " AND s.id = ?"),
    ):
        if value is not None:
            sql += clause
            params.append(value)
    if keyword:
        sql += """ AND (instr(lower(s.title), lower(?)) OR instr(lower(s.summary), lower(?))
                     OR instr(lower(s.content), lower(?)) OR instr(lower(s.topic_tag), lower(?)))"""
        params.extend([keyword] * 4)
    if slice_ids is not None:
        if not slice_ids:
            return {"slices": [], "next_offset": None}
        sql += " AND s.id IN (" + ",".join("?" for _ in slice_ids) + ")"
        params.extend(slice_ids)
    if unused:
        sql += " AND NOT EXISTS (SELECT 1 FROM usage_ledger AS u WHERE u.slice_id = s.id)"
    sql += """
        ORDER BY CASE s.importance WHEN '高' THEN 0 WHEN '中' THEN 1 ELSE 2 END,
                 r.recorded_at DESC, s.start_time DESC, s.id DESC
    """
    if slice_ids is not None:
        sql = sql[:sql.index("ORDER BY")] + " ORDER BY r.recorded_at, s.start_time, s.end_time, s.id"
    rows = []
    with database(path, readonly=True) as db:
        skipped = 0
        for row in db.execute(sql, params):
            item = dict(row)
            if not is_safe(item):
                continue
            if skipped < offset:
                skipped += 1
                continue
            if not include_content:
                item.pop("content")
            rows.append(item)
            if len(rows) > limit:
                break
    return {"slices": rows[:limit], "next_offset": offset + limit if len(rows) > limit else None}


def record_absorption(path, slice_id, ai_name, summary, is_safe):
    return record_absorptions(path, [slice_id], ai_name, summary, is_safe)[slice_id]


def record_absorptions(path, slice_ids, ai_name, summary, is_safe):
    with database(path) as db, db:
        db.execute("BEGIN IMMEDIATE")
        for slice_id in slice_ids:
            row = db.execute(SHARED_FIELDS + " AND s.id = ?", (slice_id,)).fetchone()
            if row is None or not is_safe(dict(row)):
                raise ValueError("没有找到可共享的切片。请使用 get_mcp_slices 返回的 slice_id。")
        return {slice_id: _write_absorption(db, slice_id, ai_name, summary) for slice_id in slice_ids}


def _write_absorption(db, slice_id, ai_name, summary):
    now = datetime.now().astimezone().isoformat(timespec="seconds")
    cursor = db.execute("""
        INSERT INTO usage_ledger (slice_id, ai_name, channel, used_at, absorption_summary, status)
        VALUES (?, ?, 'MCP自动', ?, ?, '已核验吸收')
        ON CONFLICT(slice_id, ai_name, channel, absorption_summary) DO NOTHING
    """, (slice_id, ai_name, now, summary))
    if cursor.rowcount:
        return cursor.lastrowid
    return db.execute("""
        SELECT id FROM usage_ledger WHERE slice_id = ? AND ai_name = ?
          AND channel = 'MCP自动' AND absorption_summary = ?
    """, (slice_id, ai_name, summary)).fetchone()["id"]


def complete_dispatch(path, dispatch_id, summary, output_path, check_safety):
    """Recheck sharing and commit the completed dispatch with its ledger receipt."""
    with database(path) as db, db:
        db.execute("BEGIN IMMEDIATE")
        dispatch = db.execute("SELECT * FROM slice_dispatches WHERE id = ? AND status = '执行中'",
                              (dispatch_id,)).fetchone()
        if dispatch is None:
            return
        target = dispatch["target_ai"]
        if target == "Codex" and output_path:
            folder = Path(path).resolve().parent / "4_AI任务产出" / f"dispatch-{dispatch_id}"
            candidate = Path(output_path)
            if (not candidate.is_absolute() or not candidate.exists() or candidate.is_symlink()
                    or not candidate.resolve().is_relative_to(folder.resolve()) or folder.is_symlink()
                    or folder.resolve() != folder):
                raise ValueError("只接受本次任务产出目录内的真实产物路径。")
        ids = dispatch_slice_ids(dict(dispatch))
        for slice_id in ids:
            row = db.execute(SHARED_FIELDS + " AND s.id = ?", (slice_id,)).fetchone()
            if row is None:
                raise ValueError("关联切片当前未获准共享，无法写入执行回执。")
            check_safety(dict(row), summary)
        for slice_id in ids:
            if target != "Codex" or db.execute("""
                SELECT 1 FROM usage_ledger WHERE slice_id = ? AND ai_name = ? AND channel = 'MCP自动'
            """, (slice_id, target)).fetchone() is None:
                _write_absorption(db, slice_id, target, summary)
        now = datetime.now().astimezone().isoformat(timespec="seconds")
        db.execute("""
            UPDATE slice_dispatches SET status = '已完成', result_summary = ?, output_path = ?, updated_at = ?, progress_note=''
            WHERE id = ?
        """, (summary, output_path, now, dispatch_id))
