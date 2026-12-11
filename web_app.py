"""Loopback-only Ring Hub console."""
import argparse
import platform_compat as fcntl
import hashlib
import json
import os
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import unicodedata
import urllib.error
import urllib.request
import webbrowser
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from threading import Lock
from typing import Annotated, Literal

from fastapi import FastAPI, File, HTTPException, Request, UploadFile
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field, StrictBool, StrictInt
from starlette.middleware.trustedhost import TrustedHostMiddleware

import dispatcher
from ring_hub_store import DB_NAME, SHARED_CATEGORIES, SHARED_FIELDS, database, delete_recording, initialize, latest_dispatches, recording_dispatches
from web_jobs import job_id, location, read_job, write_job
from 记忆分流 import (
    ProcessingError, dispatch_config, privacy_words, private_indexes, save_dispatch_config,
    perspective_settings, save_perspective_settings, active_focus_tasks, safe_user_context,
    resolve_persona_proposal, remove_focus_task, reanalyze_recording, _dispatch_overrides, topic_key,
)
from 语音记忆底座 import EXTENSIONS, file_signature

ROOT = Path(__file__).resolve().parent
HOST = "127.0.0.1"
START_PORT = 8000
MAX_UPLOAD = 256 * 1024 * 1024
ACTIVE = {"queued", "transcribing", "routing", "archiving"}
AIName = Literal["Gemini", "豆包", "ChatGPT", "Grok", "其他"]


class ManualUse(BaseModel):
    ai_name: AIName


class Conclusion(BaseModel):
    summary: str = Field(max_length=600)


class Sharing(BaseModel):
    enabled: bool


class DispatchRequest(BaseModel):
    target_ai: Literal["Codex", "Webhook助理"] | None = None
    note: str = Field(default="", max_length=2000)


class DispatchSettings(BaseModel):
    auto_dispatch: bool | None = None
    webhook_url: str | None = Field(default=None, max_length=4096)


class CodexHandoff(BaseModel):
    surface: Literal["desktop", "terminal"] = "desktop"
    release_desktop: bool = False


class IgniteRequest(BaseModel):
    angle_index: StrictInt | None = Field(default=None, ge=0)
    custom_thought: str = Field(default="", max_length=2000)


class PerspectiveUpdate(BaseModel):
    user_identity: str | None = Field(default=None, max_length=500)
    focus_tasks_text: str | None = Field(default=None, max_length=30000)
    allow_web_search: StrictBool | None = None
    auto_dispatch: StrictBool | None = None
    webhook_url: str | None = Field(default=None, max_length=4096)


def errors(code, message):
    raise HTTPException(code, message)


def now():
    return datetime.now().astimezone().isoformat(timespec="seconds")


def watcher_running(data):
    data.mkdir(exist_ok=True)
    with (data / "运行锁").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        return False


def store_upload(root, upload):
    inbox = root / "1_待处理录音"
    data = root / ".底座数据"
    original = unicodedata.normalize("NFC", (upload.filename or "").replace("\\", "/").split("/")[-1].strip())
    if any(ord(char) < 32 for char in original) or original.startswith("."):
        errors(400, "请使用普通的音频文件名。")
    name = Path(original)
    if name.suffix.lower() not in EXTENSIONS:
        errors(400, "请选择 MP3、M4A、WAV、OGG、FLAC、AAC 或 MP4 文件。")
    inbox.mkdir(exist_ok=True)
    data.mkdir(exist_ok=True)
    (data / "网页上传").mkdir(exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=inbox, prefix=".网页上传-", delete=False) as staged:
        temporary = Path(staged.name)
        try:
            size = 0
            for part in iter(lambda: upload.file.read(1024 * 1024), b""):
                size += len(part)
                if size > MAX_UPLOAD:
                    errors(413, "单个录音请控制在 256 MB 以内。")
                staged.write(part)
            if size == 0:
                errors(400, "这个录音文件是空的。")
            staged.flush()
            os.fsync(staged.fileno())
            staged.close()
            signature = file_signature(temporary)
            index = 1
            while True:
                suffix = (f" ({index})" if index > 1 else "") + name.suffix
                stem = name.stem.encode()[:230 - len(suffix.encode())].decode(errors="ignore")
                target = inbox / (stem + suffix)
                identifier = job_id(target.name)
                path = location(data, identifier)
                if path.exists() or os.path.lexists(target):
                    index += 1
                    continue
                job = {
                    "id": identifier, "filename": target.name, "signature": signature,
                    "created_at": now(), "stage": "queued", "retry": 0, "message": "",
                }
                write_job(path, job)
                try:
                    fcntl.publish_new(temporary, target)
                    job["signature"] = file_signature(target)
                    write_job(path, job)
                except FileExistsError:
                    path.unlink(missing_ok=True)
                    index += 1
                except OSError:
                    path.unlink(missing_ok=True)
                    raise
                else:
                    return job
        finally:
            staged.close()
            temporary.unlink(missing_ok=True)


def public_job(root, job):
    result = {key: job[key] for key in ("id", "filename", "created_at", "stage", "message")}
    result["recording_id"] = job.get("recording_id")
    source = root / "1_待处理录音" / job["filename"]
    if job["stage"] in ACTIVE and not source.exists():
        archive = root / "2_已处理归档"
        if result["recording_id"] and archive.exists() and any(
            file_signature(path) == job["signature"] for path in archive.iterdir()
        ):
            result["stage"] = "complete"
        else:
            result.update(stage="failed", message="这条录音已不在待处理文件夹里。")
    result["can_retry"] = result["stage"] == "failed" and file_signature(source) == job["signature"]
    return result


DETAIL = """
SELECT s.*, r.filename AS recording_filename, r.recorded_at
FROM slices s JOIN recordings r ON s.recording_id = r.id
"""


def safety(root, *, strict=False):
    try:
        words = privacy_words(root)
    except ProcessingError:
        if strict:
            errors(409, "无法读取本地隐私设置，暂时不能分享或复制。")
        return lambda _: False
    def safe(row):
        fields = ("recording_filename", "title", "summary", "content", "topic_tag")
        return not private_indexes([row[field] for field in fields], words)

    return safe


def metadata(row):
    return {key: row[key] for key in row.keys() if key != "content"}


def public_dispatch(dispatch, *, shared):
    if dispatch is None:
        return dispatch
    if shared:
        try:
            angles = json.loads(dispatch.get("angles_json", "[]"))
        except (TypeError, ValueError):
            angles = []
        return {**dispatch, "angles": angles if isinstance(angles, list) else []}
    return {key: dispatch[key] for key in ("id", "target_ai", "trigger_mode", "status", "created_at", "updated_at")}


def create_app(root=ROOT, *, start_watcher=True):
    root = Path(root).resolve()
    data = root / ".底座数据"
    db_path = root / DB_NAME
    upload_lock, spawn_lock = Lock(), Lock()
    dispatch_config_lock = Lock()
    watcher = None
    workspace = hashlib.sha256(str(root).encode()).hexdigest()[:16]

    def ensure_watcher():
        nonlocal watcher
        if not start_watcher:
            return
        with spawn_lock:
            if watcher_running(data) or (watcher is not None and watcher.poll() is None):
                return
            with (data / "网页监听.log").open("ab") as log:
                watcher = subprocess.Popen(
                    [sys.executable, "-u", "-B", str(root / "语音记忆底座.py")],
                    cwd=root, stdout=log, stderr=subprocess.STDOUT,
                    stdin=subprocess.DEVNULL, **fcntl.process_group_options(),
                )

    @asynccontextmanager
    async def startup(_):
        initialize(db_path)
        ensure_watcher()
        dispatcher.wake(root)
        yield

    app = FastAPI(title="指环终端", docs_url=None, redoc_url=None, openapi_url=None, lifespan=startup)
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=["localhost", HOST])

    @app.middleware("http")
    async def protect_local(request: Request, call_next):
        if request.url.path.startswith("/api/"):
            origin = request.headers.get("origin")
            same_origin = f"{request.url.scheme}://{request.headers.get('host')}"
            if request.headers.get("sec-fetch-site") == "cross-site" or (origin and origin != same_origin):
                return JSONResponse({"detail": "此接口仅供本机控制台使用。"}, status_code=403)
            if request.method not in {"GET", "HEAD"} and request.headers.get("x-ring-console") != "1":
                return JSONResponse({"detail": "请在控制台内操作。"}, status_code=403)
            total = request.headers.get("content-length", "")
            if total.isdecimal() and int(total) > MAX_UPLOAD + 1024 * 1024:
                return JSONResponse({"detail": "单个录音请控制在 256 MB 以内。"}, status_code=413)
        response = await call_next(request)
        response.headers["Cache-Control"] = "no-store"
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Referrer-Policy"] = "no-referrer"
        response.headers["Content-Security-Policy"] = (
            "default-src 'self'; frame-ancestors 'none'; object-src 'none'; base-uri 'none'; form-action 'self'"
        )
        return response

    assets = ROOT / "web_console"
    app.mount("/assets", StaticFiles(directory=assets), name="assets")

    @app.get("/")
    def index():
        return FileResponse(assets / "index.html")

    @app.get("/api/health")
    def health():
        return {"service": "ring_hub_web", "workspace": workspace}

    def dispatch_settings():
        try:
            auto_dispatch, webhook_url = dispatch_config(root)
        except ProcessingError:
            auto_dispatch, webhook_url = False, ""
        return {"auto_dispatch": auto_dispatch, "has_webhook": bool(webhook_url)}

    def dispatch_tasks(db, safe, recording_id=None):
        tasks = []
        try:
            words = privacy_words(root)
        except ProcessingError:
            words = None
        for task in recording_dispatches(db, recording_id):
            members = []
            for identifier in task["slice_ids"]:
                member = db.execute(SHARED_FIELDS + " AND s.id=?", (identifier,)).fetchone()
                if member is not None and safe(member):
                    members.append({key: member[key] for key in ("slice_id", "title", "summary", "content", "start_time", "end_time", "recording_id")})
            visible = (len(members) == len(task["slice_ids"]) and words is not None
                       and not private_indexes([json.dumps(task, ensure_ascii=False)], words))
            entry = public_dispatch(task, shared=visible)
            anchor = db.execute("SELECT recording_id FROM slices WHERE id=?", (task["slice_id"],)).fetchone()
            entry = {**entry, "recording_id": anchor[0], "slices": members,
                     "slice_ids": [member["slice_id"] for member in members]}
            tasks.append(entry)
        return tasks


    def persona_payload(db, recording_id=None):
        try:
            words = privacy_words(root)
            focus = active_focus_tasks(root)
            digest = safe_user_context(root, words)["persona_digest"]
            excluded = _dispatch_overrides(root).get("dismissed_topics", [])
            if not isinstance(excluded, list) or any(not isinstance(topic, str) for topic in excluded):
                raise ProcessingError("已忽略话题格式无效。")
            query = "SELECT p.* FROM persona_proposals p JOIN recordings r ON r.id=p.recording_id WHERE p.status='pending'"
            parameters = ()
            if recording_id is not None:
                query += " AND p.recording_id=?"
                parameters = (recording_id,)
            proposals = [dict(row) for row in db.execute(query + " ORDER BY p.id DESC", parameters)
                         if not private_indexes([row[key] for key in ("topic_tag", "focus_line", "reason")], words)
                         and not any(topic_key(topic) == topic_key(row["topic_tag"]) for topic in excluded)]
            return {"active_focus_tags": [item["topic_tag"] for item in focus], "active_focus_tasks": focus,
                    "persona_proposals": proposals, "persona_digest": digest}
        except ProcessingError:
            return {"active_focus_tags": [], "active_focus_tasks": [], "persona_proposals": [], "persona_digest": ""}

    @app.get("/api/state")
    def state():
        safe = safety(root)
        with database(db_path, readonly=True) as db:
            db.execute("BEGIN")
            dispatches = latest_dispatches(db)
            tasks = dispatch_tasks(db, safe)
            safe_tasks = {task["id"] for task in tasks if "task_prompt" in task}
            recordings = [dict(row) for row in db.execute("""
                SELECT r.id,r.filename,r.recorded_at,r.duration_sec,r.summary,
                    SUM(CASE WHEN s.category IN ('已匹配任务','高价值待建档') THEN 1 ELSE 0 END) AS valid_count
                FROM recordings r LEFT JOIN slices s ON s.recording_id=r.id
                GROUP BY r.id ORDER BY r.recorded_at DESC,r.id DESC
            """)]
            for recording in recordings:
                recording["dispatches"] = [task for task in tasks if task["recording_id"] == recording["id"]]
            shared = [metadata(row) for row in db.execute(SHARED_FIELDS + """
                ORDER BY s.category,s.topic_tag,r.recorded_at DESC,s.start_time,s.id
            """) if safe(row)]
            for row in shared:
                task = dispatches.get(row["slice_id"])
                row["dispatch"] = public_dispatch(task, shared=bool(task and task["id"] in safe_tasks))
            use_rows = [dict(row) for row in db.execute("""
                SELECT l.id AS ledger_id,l.slice_id,l.ai_name,l.channel,l.used_at,l.absorption_summary,l.status,
                    s.title,s.importance,s.importance_reason,s.skip_reason,s.start_time,s.end_time,s.recording_id,r.filename AS recording_filename
                FROM usage_ledger l JOIN slices s ON l.slice_id=s.id
                JOIN recordings r ON s.recording_id=r.id ORDER BY l.used_at DESC,l.id DESC
            """)]
            zone = {row[0]: row[1] for row in db.execute("""
                SELECT category,COUNT(*) FROM slices WHERE category IN ('隐私隔离','无效闲聊') GROUP BY category
            """)}
            persona = persona_payload(db)
        recorded_uses = {row["slice_id"] for row in use_rows}
        eligible = {row["slice_id"] for row in shared}
        urgency = {"高": 0, "中": 1, "低": 2}
        unused = [row for row in shared if row["slice_id"] not in recorded_uses]
        unused.sort(key=lambda row: (row["recorded_at"], row["start_time"]), reverse=True)
        unused.sort(key=lambda row: urgency[row["importance"]])
        for row in use_rows:
            row["can_copy"] = row["slice_id"] in eligible
            task = dispatches.get(row["slice_id"])
            row["dispatch"] = public_dispatch(task, shared=row["can_copy"] and bool(task and task["id"] in safe_tasks))
        return {"recordings": recordings, "shared": shared, "ledger": use_rows, "unused": unused,
                "zone": zone, "watcher_running": watcher_running(data), "dispatch_config": dispatch_settings(), **persona}

    @app.get("/api/recordings/{identifier}")
    def recording(identifier: str):
        safe = safety(root)
        with database(db_path, readonly=True) as db:
            db.execute("BEGIN")
            row = db.execute("SELECT * FROM recordings WHERE id=?", (identifier,)).fetchone()
            if row is None:
                errors(404, "找不到这条录音。")
            slices = []
            dispatches = latest_dispatches(db, identifier)
            tasks = dispatch_tasks(db, safe, identifier)
            safe_tasks = {task["id"] for task in tasks if "task_prompt" in task}
            for item in db.execute(DETAIL + " WHERE s.recording_id=? ORDER BY s.start_time,s.id", (identifier,)):
                can_share = item["category"] in SHARED_CATEGORIES and safe(item)
                task = dispatches.get(item["id"])
                dispatch = public_dispatch(task, shared=can_share and item["in_mcp"] == 1 and bool(task and task["id"] in safe_tasks))
                slices.append({**dict(item), "can_share": can_share, "dispatch": dispatch})
            return {"recording": dict(row), "slices": slices, "dispatches": tasks, "dispatch_config": dispatch_settings(),
                    **persona_payload(db, identifier)}

    @app.post("/api/dispatches/{dispatch_id}/ignite", status_code=202)
    def ignite(dispatch_id: int, request: IgniteRequest):
        try:
            return {"dispatch": public_dispatch(dispatcher.ignite_dispatch(root, dispatch_id, request.angle_index,
                                                                          request.custom_thought), shared=True)}
        except LookupError as error:
            errors(404, str(error))
        except (ValueError, ProcessingError) as error:
            errors(409, str(error))

    def resolve_proposal(proposal_id, decision):
        try:
            proposal = resolve_persona_proposal(root, proposal_id, decision)
        except LookupError as error:
            errors(404, str(error))
        except (ValueError, ProcessingError) as error:
            errors(409, str(error))
        except OSError:
            errors(409, "本机画像文件暂时无法写入，请稍后重试。")
        with database(db_path, readonly=True) as db:
            return {"proposal": proposal, **persona_payload(db)}

    @app.post("/api/persona/proposals/{proposal_id}/accept")
    def accept_proposal(proposal_id: int):
        return resolve_proposal(proposal_id, "accepted")

    @app.post("/api/persona/proposals/{proposal_id}/dismiss")
    def dismiss_proposal(proposal_id: int):
        return resolve_proposal(proposal_id, "dismissed")

    @app.delete("/api/persona/focus/{task_index}")
    def delete_focus(task_index: int):
        try:
            result = remove_focus_task(root, task_index)
        except LookupError as error:
            errors(404, str(error))
        except (ValueError, ProcessingError) as error:
            errors(409, str(error))
        except OSError:
            errors(409, "本机画像文件暂时无法写入，请稍后重试。")
        with database(db_path, readonly=True) as db:
            return {**result, **persona_payload(db)}

    @app.post("/api/recordings/{identifier}/reanalyze")
    def reanalyze(identifier: str):
        try:
            reanalyze_recording(root, identifier)
        except LookupError as error:
            errors(404, str(error))
        except (ProcessingError, ValueError) as error:
            errors(409, str(error))
        dispatcher.wake(root)
        return recording(identifier)

    @app.get("/api/perspective")
    def get_perspective():
        try:
            return {**perspective_settings(root), "privacy_notice": "命中本地隐私词的身份或任务行仅保存在本机，云端分流前会被过滤。"}
        except ProcessingError as error:
            errors(409, str(error))

    @app.put("/api/perspective")
    def put_perspective(update: PerspectiveUpdate):
        updates = update.model_dump(exclude_none=True)
        try:
            if "webhook_url" in updates:
                updates["webhook_url"] = updates["webhook_url"].strip()
                dispatcher.validate_webhook_url(updates["webhook_url"])
            with dispatch_config_lock:
                settings = save_perspective_settings(root, updates)
            words = privacy_words(root)
            blocked = bool(private_indexes([settings["user_identity"]], words) or
                           private_indexes(settings["focus_tasks_text"].splitlines(), words))
        except (ProcessingError, ValueError) as error:
            errors(422, str(error))
        if settings["auto_dispatch"]:
            dispatcher.wake(root)
        return {**settings, "privacy_filtered": blocked,
                "privacy_notice": "命中本地隐私词的身份或任务行仅保存在本机，云端分流前会被过滤。"}

    @app.post("/api/dispatches/{dispatch_id}/cancel")
    def stop_dispatch(dispatch_id: int):
        try:
            result = dispatcher.cancel_dispatch(root, dispatch_id)
        except LookupError as error:
            errors(404, str(error))
        stopped = result["result_summary"] == "已由用户手动停止。"
        message = "已停止本地任务；已发送的外部请求可能已被远端接收。" if stopped else "任务已结束，无需停止。"
        return {"dispatch": result, "message": message}

    @app.post("/api/slices/{identifier}/dispatch", status_code=202)
    def dispatch_slice(identifier: str, request: DispatchRequest | None = None):
        request = request or DispatchRequest()
        try:
            return {"dispatch": dispatcher.manual_dispatch(root, identifier, request.target_ai, request.note)}
        except LookupError as error:
            errors(404, str(error))
        except (ValueError, ProcessingError) as error:
            errors(409, str(error))

    @app.put("/api/dispatch-config")
    def update_dispatch_config(update: DispatchSettings):
        with dispatch_config_lock:
            try:
                auto_dispatch, url = dispatch_config(root)
            except ProcessingError as error:
                if update.auto_dispatch is None or update.webhook_url is None:
                    errors(409, str(error))
                auto_dispatch, url = update.auto_dispatch, ""
            if update.auto_dispatch is not None:
                auto_dispatch = update.auto_dispatch
            if update.webhook_url is not None:
                url = update.webhook_url.strip()
            try:
                dispatcher.validate_webhook_url(url)
            except ValueError as error:
                errors(422, str(error))
            data.mkdir(exist_ok=True)
            save_dispatch_config(root, AUTO_DISPATCH=auto_dispatch, WEBHOOK_URL=url)
        if auto_dispatch:
            dispatcher.wake(root)
        return {"auto_dispatch": auto_dispatch, "has_webhook": bool(url)}

    @app.post("/api/dispatches/{dispatch_id}/continue-codex")
    def continue_codex(dispatch_id: int, request: CodexHandoff | None = None):
        request = request or CodexHandoff()
        try:
            return dispatcher.resume_codex(root, dispatch_id, request.surface, release_desktop=request.release_desktop)
        except LookupError as error:
            errors(404, str(error))
        except (dispatcher.DispatchError, ValueError, ProcessingError) as error:
            errors(409, str(error))

    @app.delete("/api/recordings/{identifier}")
    def remove_recording(identifier: str):
        for path in data.glob("*.json"):
            receipt = read_job(path) or {}
            pending = (receipt.get("routing_plan") or {}).get("recording") or {}
            if pending.get("id") == identifier:
                errors(409, "这条录音仍在处理或归档，暂时不能删除。")
        if not delete_recording(db_path, identifier):
            errors(404, "找不到这条录音。")
        return {"ok": True}

    @app.get("/api/zone")
    def zone(category: Literal["隐私隔离", "无效闲聊"]):
        with database(db_path, readonly=True) as db:
            return [metadata(row) for row in db.execute(
                DETAIL + " WHERE s.category=? ORDER BY r.recorded_at DESC,s.start_time,s.id", (category,)
            )]

    @app.get("/api/zone/{identifier}")
    def zone_content(identifier: str):
        with database(db_path, readonly=True) as db:
            row = db.execute(DETAIL + " WHERE s.id=? AND s.category IN ('隐私隔离','无效闲聊')",
                             (identifier,)).fetchone()
        if row is None:
            errors(404, "这个切片已不在隔离区或回收站。")
        return dict(row)

    @app.put("/api/slices/{identifier}/sharing")
    def sharing(identifier: str, update: Sharing):
        with database(db_path) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(DETAIL + " WHERE s.id=?", (identifier,)).fetchone()
            if row is None:
                errors(404, "找不到这个切片。")
            if update.enabled and (row["category"] not in SHARED_CATEGORIES or not safety(root, strict=True)(row)):
                errors(409, "这个切片未通过隐私检查，不能加入共享。")
            db.execute("UPDATE slices SET in_mcp=? WHERE id=?", (int(update.enabled), identifier))
        return {"ok": True}

    @app.post("/api/slices/{identifier}/recover")
    def recover(identifier: str):
        with database(db_path) as db, db:
            result = db.execute("""
                UPDATE slices SET category='高价值待建档', in_mcp=0
                WHERE id=? AND category='无效闲聊'
            """, (identifier,))
            if not result.rowcount:
                errors(409, "只有回收站里的闲聊切片可以捞回。")
        return {"ok": True}

    def clean_slice(db, identifier):
        row = db.execute(SHARED_FIELDS + " AND s.id=?", (identifier,)).fetchone()
        if row is None or not safety(root, strict=True)(row):
            errors(409, "此切片当前不允许复制或记账。")
        return row

    @app.get("/api/slices/{identifier}/clipboard")
    def clipboard(identifier: str):
        with database(db_path, readonly=True) as db:
            row = clean_slice(db, identifier)
        return {"content": row["content"]}

    @app.post("/api/slices/{identifier}/manual-use")
    def manual_use(identifier: str, use: ManualUse):
        with database(db_path) as db, db:
            db.execute("BEGIN IMMEDIATE")
            clean_slice(db, identifier)
            db.execute("""
                INSERT INTO usage_ledger(slice_id,ai_name,channel,used_at,absorption_summary,status)
                VALUES (?,?,'手动一键销账',?,'','已标记使用')
                ON CONFLICT(slice_id,ai_name,channel,absorption_summary) DO NOTHING
            """, (identifier, use.ai_name, now()))
            entry = db.execute("""
                SELECT id FROM usage_ledger WHERE slice_id=? AND ai_name=?
                AND channel='手动一键销账' AND absorption_summary=''
            """, (identifier, use.ai_name)).fetchone()[0]
        return {"ledger_id": entry}

    @app.patch("/api/ledger/{identifier}")
    def edit_summary(identifier: int, conclusion: Conclusion):
        with database(db_path) as db, db:
            try:
                result = db.execute("""
                    UPDATE usage_ledger SET absorption_summary=?
                    WHERE id=? AND channel='手动一键销账'
                """, (conclusion.summary.strip(), identifier))
            except sqlite3.IntegrityError:
                errors(409, "这个 AI 已经有一笔同样的结论。")
            if not result.rowcount:
                errors(404, "找不到可编辑的手动记录。")
        return {"ok": True}

    @app.post("/api/uploads", status_code=202)
    def upload(file: Annotated[UploadFile, File()]):
        with upload_lock:
            job = store_upload(root, file)
        ensure_watcher()
        return public_job(root, job)

    @app.get("/api/jobs")
    def jobs():
        with upload_lock:
            items = [j for path in (data / "网页上传").glob("*.json") if (j := read_job(path))]
            items.sort(key=lambda job: job["created_at"], reverse=True)
            return [public_job(root, job) for index, job in enumerate(items)
                    if job["stage"] in ACTIVE or index < 12]

    @app.post("/api/jobs/{identifier}/retry")
    def retry(identifier: str):
        if len(identifier) != 64 or any(char not in "0123456789abcdef" for char in identifier):
            errors(404, "找不到这个上传任务。")
        with upload_lock:
            path = location(data, identifier)
            job = read_job(path)
            if not job or job["stage"] != "failed" or not public_job(root, job)["can_retry"]:
                errors(409, "这个任务现在不能重试。")
            job.update(stage="queued", message="", retry=job["retry"] + 1)
            write_job(path, job)
        ensure_watcher()
        return public_job(root, job)

    return app


def launch():
    data = ROOT / ".底座数据"
    data.mkdir(exist_ok=True)
    expected = hashlib.sha256(str(ROOT).encode()).hexdigest()[:16]
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def ready(url):
        try:
            with opener.open(url + "/api/health", timeout=0.6) as response:
                value = json.load(response)
        except (OSError, ValueError):
            return False
        return value == {"service": "ring_hub_web", "workspace": expected}

    with (data / "网页启动锁").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        for port in range(START_PORT, START_PORT + 12):
            url = f"http://{HOST}:{port}"
            if ready(url):
                break
            with socket.socket() as check:
                try:
                    check.bind((HOST, port))
                except OSError:
                    continue
            with (data / "网页服务.log").open("ab") as log:
                process = subprocess.Popen(
                    [sys.executable, "-B", __file__, "--port", str(port)],
                    cwd=ROOT, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
                    **fcntl.process_group_options(),
                )
            for _ in range(60):
                if ready(url):
                    break
                if process.poll() is not None:
                    break
                time.sleep(0.2)
            if ready(url):
                break
            print("网页服务未能启动。请查看 .底座数据 中的网页服务日志。")
            return 1
        else:
            print("没有可用的本机网页端口。")
            return 1
    print(f"指环终端已打开  {url}", flush=True)
    if not webbrowser.open(url):
        print("浏览器没有自动打开，可在浏览器输入上面的地址。", flush=True)
    return 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=START_PORT)
    parser.add_argument("--launch", action="store_true")
    options = parser.parse_args()
    if options.launch:
        raise SystemExit(launch())
    import uvicorn
    uvicorn.run(create_app(), host=HOST, port=options.port, proxy_headers=False, access_log=False)
