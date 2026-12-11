import argparse
import fcntl
import hashlib
import json
import logging
import os
import platform
import re
import stat
import tempfile
import time
import warnings
from datetime import datetime
from pathlib import Path

from opencc import OpenCC

from dispatcher import wake as wake_dispatcher
from 记忆分流 import (
    DIRECTORIES, RAW_DIRECTORY, ProcessingError, api_config,
    clean_recycling, dispatch_config, pending_dispatches, process_text, validate_api_config,
)
from ring_hub_store import DB_NAME, initialize, save_recording
from web_jobs import recording_job, report as report_web_job


ROOT = Path(__file__).resolve().parent
INBOX = ROOT / "1_待处理录音"
ARCHIVE = ROOT / "2_已处理归档"
MEMORY = ROOT / "3_个人记忆库"
DATA = ROOT / ".底座数据"
MODEL_NAME = "large-v3-turbo"
MODEL = DATA / "模型" / MODEL_NAME
MODEL_REPO = "dropbox-dash/faster-whisper-large-v3-turbo"
MODEL_REVISION = "0a363e9161cbc7ed1431c9597a8ceaf0c4f78fcf"
MODEL_FILES = ("config.json", "model.bin", "preprocessor_config.json", "tokenizer.json", "vocabulary.json")
MODEL_ENDPOINT = "https://huggingface.co"
MODEL_MIRROR = "https://hf-mirror.com"
TRANSCRIPTION_PROMPT = (
    "请用规范的简体中文转写，保留自然的标点和专业词的标准写法。"
    "这是一段关于人工智能项目讨论的中文语音记录，可能包含以下词汇："
    "Agent、Demo、AideMemo、MCP、Codex、Grok、Gemini、ChatGPT、豆包、Manus、"
    "反馈机制、数据底座、自动分发、隐私拦截、专利。"
)
SIMPLIFIED_CHINESE = OpenCC("tw2s")
CHINESE_COMMA = re.compile(r"(?<=[\u3400-\u9fff]),[ \t]*|,[ \t]*(?=[\u3400-\u9fff])")
EXTENSIONS = {".mp3", ".m4a", ".wav", ".ogg", ".flac", ".aac", ".mp4"}
CONFIG_FILES = ("API配置.txt", "我的任务清单.txt", "本地隐私拦截词.txt", ".底座数据/分发配置.json")
POLL_SECONDS = 2
STABLE_SECONDS = 2 * POLL_SECONDS


def prepare_model():
    if all((MODEL / name).is_file() and (MODEL / name).stat().st_size > 0 for name in MODEL_FILES):
        return

    os.environ.setdefault("HF_HUB_ETAG_TIMEOUT", "10")
    os.environ.setdefault("HF_HUB_DOWNLOAD_TIMEOUT", "20")
    from huggingface_hub import snapshot_download
    from huggingface_hub.utils import HfHubHTTPError, LocalEntryNotFoundError
    from requests.exceptions import RequestException

    def download(endpoint):
        snapshot_download(
            MODEL_REPO,
            revision=MODEL_REVISION,
            endpoint=endpoint,
            local_dir=MODEL,
            allow_patterns=MODEL_FILES,
            token=False,
            max_workers=2,
        )
        if not all((MODEL / name).is_file() for name in MODEL_FILES):
            raise LocalEntryNotFoundError("模型文件尚未下载齐全")

    print(f"正在准备 {MODEL_NAME} 中文转写模型，首次下载约 1.62 GB，请稍候……")
    try:
        download(MODEL_ENDPOINT)
    except (HfHubHTTPError, LocalEntryNotFoundError, RequestException, RuntimeError) as error:
        print(f"Hugging Face 下载遇到问题（{type(error).__name__}），正在切换到国内镜像重试……")
        os.environ["HF_ENDPOINT"] = MODEL_MIRROR
        download(os.environ["HF_ENDPOINT"])


def file_signature(path):
    try:
        info = path.lstat()
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(info.st_mode) or info.st_size == 0:
        return None
    return [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns]


def available_name(folder, stem, extension, suffix):
    index = 0
    while True:
        ending = ""
        if index > 0:
            if suffix:
                ending = f"_{suffix}"
                if index > 1:
                    ending += f"_{index:02d}"
            else:
                ending = f"_{index + 1:02d}"
        ending += extension
        shortened_stem = stem.encode()[: 255 - len(ending.encode())].decode(errors="ignore")
        candidate = folder / (shortened_stem + ending)
        if not os.path.lexists(candidate):
            return candidate
        index += 1


def atomic_write(path, content, *, replace=False):
    with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".正在保存-", delete=False) as temporary:
        temporary_path = Path(temporary.name)
        try:
            temporary.write(content)
            temporary.flush()
            os.fsync(temporary.fileno())
            if replace:
                os.replace(temporary_path, path)
            else:
                os.link(temporary_path, path)
        finally:
            temporary_path.unlink(missing_ok=True)


def timestamp(seconds):
    milliseconds = round(seconds * 1000)
    minutes, milliseconds = divmod(milliseconds, 60_000)
    hours, minutes = divmod(minutes, 60)
    seconds, milliseconds = divmod(milliseconds, 1000)
    return f"{hours:02d}:{minutes:02d}:{seconds:02d}.{milliseconds:03d}"


def normalize_transcript(text):
    return CHINESE_COMMA.sub("，", SIMPLIFIED_CHINESE.convert(text.strip()))


def transcribe(model, path, recorded_at, *, on_progress=None):
    print(f"正在离线转写文字，请稍候…… {path.name}")
    segments, info = model.transcribe(
        str(path), language="zh", task="transcribe", vad_filter=True,
        initial_prompt=TRANSCRIPTION_PROMPT, word_timestamps=False, beam_size=1,
        best_of=1, condition_on_previous_text=False,
    )
    paragraphs = []
    timings = []
    duration = float(getattr(info, "duration", 0) or 0)
    next_report = 0
    for segment in segments:
        duration = max(duration, segment.end)
        if on_progress and time.monotonic() >= next_report:
            percent = min(100, round(100 * segment.end / duration)) if duration else 0
            on_progress(f"本地转写 {percent}%（{timestamp(segment.end).split('.')[0]} / {timestamp(duration).split('.')[0]}）")
            next_report = time.monotonic() + 2
        text = segment.text.strip()
        if text:
            text = normalize_transcript(text)
            timings.append([{"text": text, "start_time": timestamp(segment.start), "end_time": timestamp(segment.end)}])
            paragraphs.append(
                f"**[{timestamp(segment.start)} – {timestamp(segment.end)}]**\n\n"
                f"{text}"
            )

    # Some filename characters have special meaning in Markdown.
    original_name = path.name.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    original_name = "".join("\\" + char if char in "\\`*_[]~|" else char for char in original_name)
    original_name = original_name.replace("\n", "\\n").replace("\r", "\\r")
    transcript = "\n\n".join(paragraphs) or "（这段录音里没有识别到可转写的语音。）"
    document = (
        "# 录音逐字稿\n\n"
        f"- 记录时间（转写开始）：{recorded_at.isoformat(sep=' ', timespec='seconds')}\n"
        f"- 原音频文件名：{original_name}\n\n"
        f"## 中文逐字稿\n\n{transcript}\n"
    ).encode("utf-8")
    return document, timings, round(duration, 3)


def process_recording(model, source, signature):
    # This receipt lets a restart finish archiving an already saved transcript.
    receipt = DATA / (hashlib.sha256(os.fsencode(source.name)).hexdigest() + ".json")
    progress = json.loads(receipt.read_text(encoding="utf-8")) if receipt.exists() else None
    if progress and progress["signature"] == signature:
        transcript_path = MEMORY / RAW_DIRECTORY / progress["transcript"]
        if not transcript_path.is_file() or hashlib.sha256(transcript_path.read_bytes()).hexdigest() != progress["digest"]:
            progress = None
    else:
        progress = None

    if progress is None:
        recorded_at = datetime.now().astimezone()
        report_web_job(DATA, source, signature, "transcribing")
        content, timings, duration = transcribe(model, source, recorded_at, on_progress=lambda message:
            report_web_job(DATA, source, signature, "transcribing", message=message))
        if file_signature(source) != signature:
            print(f"录音仍在变化，将等它稳定后再处理：{source.name}")
            return
        prefix = recorded_at.strftime("%Y%m%d_%H%M%S")
        transcript_path = available_name(MEMORY / RAW_DIRECTORY, f"{prefix}_{source.stem}", ".md", "")
        archive_path = available_name(ARCHIVE, source.stem, source.suffix, prefix)
        progress = {
            "signature": signature,
            "transcript": transcript_path.name,
            "digest": hashlib.sha256(content).hexdigest(),
            "archive": archive_path.name,
            "filename": source.name,
            "recorded_at": recorded_at.isoformat(sep=" ", timespec="minutes"),
            "duration_sec": duration,
            "timed_sentences": timings,
        }
        atomic_write(receipt, json.dumps(progress).encode(), replace=True)
        atomic_write(transcript_path, content)
    else:
        print(f"原始逐字稿已保存，继续处理：{source.name}")

    if file_signature(source) != signature:
        print(f"录音仍在变化，暂时保留在待处理文件夹：{source.name}")
        return

    def save_progress():
        atomic_write(receipt, json.dumps(progress, ensure_ascii=False).encode("utf-8"), replace=True)

    report_web_job(DATA, source, signature, "routing")
    summary = process_text(ROOT, MEMORY, transcript_path, progress, save_progress, atomic_write,
                           on_progress=lambda message: report_web_job(DATA, source, signature, "routing", message=message))
    if file_signature(source) != signature:
        print(f"录音在处理时发生变化，已保留待处理文件：{source.name}")
        return
    plan = progress["routing_plan"]
    dispatches = pending_dispatches(ROOT, transcript_path, plan)
    save_recording(ROOT / DB_NAME, plan["recording"], plan["slices"], dispatches=dispatches,
                   persona_proposals=plan.get("new_focus_proposals", []))
    try:
        auto_dispatch, _ = dispatch_config(ROOT)
    except ProcessingError as error:
        print(error)
    else:
        if auto_dispatch:
            wake_dispatcher(ROOT)
    report_web_job(DATA, source, signature, "archiving", recording_id=plan["recording"]["id"])
    print(f"已写入本地数据库，记录了 {len(plan['slices'])} 个切片的来源和时间段。")

    archive_path = ARCHIVE / progress["archive"]
    while True:
        try:
            os.link(source, archive_path, follow_symlinks=False)
            break
        except FileExistsError:
            if file_signature(archive_path) == signature:
                break
            suffix = datetime.now().strftime("%Y%m%d_%H%M%S")
            archive_path = available_name(ARCHIVE, source.stem, source.suffix, suffix)
            progress["archive"] = archive_path.name
            atomic_write(receipt, json.dumps(progress).encode(), replace=True)

    if file_signature(source) == signature and file_signature(archive_path) == signature:
        source.unlink()
        receipt.unlink(missing_ok=True)
        report_web_job(DATA, source, signature, "complete", message="")
        print(f"转写完成！已生成记忆文件「{transcript_path.name}」，原录音已移入归档「{archive_path.name}」。")
        print(summary)
    else:
        print(f"录音在归档时发生变化，已保留待处理文件：{source.name}")


def watch(model):
    print("底座已启动。请把录音拖入「1_待处理录音」。按 Ctrl+C 可以停止。")
    try:
        key, provider, cloud_model = api_config(ROOT)
        validate_api_config(key, provider, cloud_model)
    except ProcessingError as error:
        print(error)
    else:
        if key:
            provider_name = "DeepSeek" if provider == "deepseek" else "阿里云百炼"
            print(f"已读取 {provider_name} 的 API 配置。处理录音时会连接云端整理文字。")
    observed = {}
    next_cleanup = 0
    while True:
        if time.monotonic() >= next_cleanup:
            clean_recycling(MEMORY)
            next_cleanup = time.monotonic() + 3600
        config_signature = tuple(file_signature(ROOT / name) for name in CONFIG_FILES)
        current = {}
        for path in sorted(INBOX.iterdir()):
            if path.name.startswith(".") or path.suffix.lower() not in EXTENSIONS:
                continue
            signature = file_signature(path)
            if signature is None:
                continue
            previous = observed.get(path)
            now = time.monotonic()
            if previous is None or previous[0] != signature:
                if previous is None:
                    print(f"发现新录音：{path.name}，正在等待文件复制完成……")
                current[path] = (signature, now, None)
                continue
            current[path] = previous
            _, unchanged_since, failed_with = previous
            job = recording_job(DATA, path, signature) if failed_with is not None else None
            retry = job.get("retry", 0) if job else 0
            if failed_with in ((config_signature, retry), ("recording", retry)) or now - unchanged_since < STABLE_SECONDS:
                continue
            try:
                if failed_with is not None:
                    print(f"配置已更新，继续处理待办录音：{path.name}")
                process_recording(model, path, signature)
            except ProcessingError as error:
                current[path] = (signature, unchanged_since, (config_signature, retry))
                report_web_job(DATA, path, signature, "failed", message=str(error))
                print(f"「{path.name}」的原始逐字稿已保存，原录音仍在待处理文件夹。{error}")
            except Exception as error:
                current[path] = (signature, unchanged_since, ("recording", retry))
                report_web_job(DATA, path, signature, "failed", message="处理遇到问题。原录音仍在待处理文件夹，可以重试。")
                print(f"处理失败：{path.name}。原录音会保留；处理问题后可重启底座再试。详情：{error}")
        observed = current
        time.sleep(POLL_SECONDS)


def main():
    parser = argparse.ArgumentParser(description="本地个人语音记忆底座")
    parser.add_argument("--prepare-model", action="store_true", help=f"下载并检查本地 {MODEL_NAME} 模型后退出")
    args = parser.parse_args()

    for directory in (INBOX, ARCHIVE, MEMORY, DATA):
        directory.mkdir(exist_ok=True)
    for name in (RAW_DIRECTORY, *DIRECTORIES.values()):
        (MEMORY / name).mkdir(exist_ok=True)

    with (DATA / "运行锁").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("底座已在另一个窗口运行，请使用那个窗口。")
            return 0

        try:
            initialize(ROOT / DB_NAME)
            wake_dispatcher(ROOT)
            prepare_model()
            import ctranslate2
            from faster_whisper import WhisperModel

            ctranslate2.set_log_level(logging.ERROR)
            if platform.system() == "Darwin" and platform.machine() == "arm64":
                # Accelerate reports spurious floating-point warnings on some Apple chips (NumPy #28687).
                warnings.filterwarnings(
                    "ignore", message=r"(divide by zero|overflow|invalid value) encountered in matmul",
                    category=RuntimeWarning, module=r"faster_whisper\.feature_extractor",
                )
            print(f"正在加载本机的 {MODEL_NAME} 语音模型（int8）……")
            model = WhisperModel(str(MODEL), device="cpu", compute_type="int8", local_files_only=True,
                                 cpu_threads=max(4, (os.cpu_count() or 4) - 1))
            if args.prepare_model:
                print(f"{MODEL_NAME} 模型已准备好，可以离线转写。")
            else:
                watch(model)
        except KeyboardInterrupt:
            print("\n底座已停止。下次启动会继续检查待处理录音。")
            return 130 if args.prepare_model else 0
        except Exception as error:
            print(f"底座未能启动：{error}")
            print("如果模型还没下载完，请在网络恢复后双击启动脚本再试。")
            return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
