"""Progress records for recordings submitted through the local webpage."""

import hashlib
import json
import os
import tempfile
import unicodedata


def job_id(filename):
    return hashlib.sha256(unicodedata.normalize("NFC", filename).encode()).hexdigest()


def location(data, identifier):
    return data / "网页上传" / f"{identifier}.json"


def read_job(path):
    try:
        job = json.loads(path.read_text(encoding="utf-8"))
        return job if isinstance(job, dict) else None
    except (OSError, ValueError):
        return None


def write_job(path, job):
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as file:
        try:
            json.dump(job, file, ensure_ascii=False)
            file.flush()
            os.replace(file.name, path)
        finally:
            if os.path.exists(file.name):
                os.unlink(file.name)


def recording_job(data, source, signature):
    path = location(data, job_id(source.name))
    job = read_job(path)
    if job and job.get("signature") == signature:
        return job
    return None


def report(data, source, signature, stage, **extra):
    job = recording_job(data, source, signature)
    if job:
        try:
            write_job(location(data, job["id"]), {**job, "stage": stage, "message": "", **extra})
        except OSError:
            # A presentation-only progress update must not interrupt recording storage.
            pass
