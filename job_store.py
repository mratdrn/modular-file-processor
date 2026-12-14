import logging
import threading
import uuid
from datetime import datetime, timezone

from protocol import ServiceError


def timestamp():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


class Job:
    def __init__(self, operation, filename):
        self.job_id = uuid.uuid4().hex
        self.operation = operation
        self.filename = filename
        self.status = "WAITING_FOR_UPLOAD"
        self.error = None
        self.result = None
        self.report_filename = None
        self.created_at = self.updated_at = timestamp()
        self.revision = 0
        self.lock = threading.RLock()
        self.upload_lock = threading.Lock()

    def view(self):
        return {key: getattr(self, key) for key in
                ("job_id", "operation", "filename", "status", "error", "created_at", "updated_at", "revision")}


class JobStore:
    def __init__(self):
        self.jobs = {}
        self.lock = threading.Lock()
        self.publish = lambda event: None

    def add(self, job):
        with self.lock:
            self.jobs[job.job_id] = job
        with job.lock:
            self.event(job, "created")

    def get(self, job_id):
        with self.lock:
            job = self.jobs.get(job_id)
        if job is None:
            raise ServiceError("JOB_NOT_FOUND", "Unknown job ID.", 404)
        return job

    def event(self, job, event):
        job.revision += 1
        job.updated_at = timestamp()
        logging.info("job_id=%s event=%s status=%s error=%s", job.job_id, event, job.status, job.error)
        self.publish({"event": event, "job": job.view()})

    def snapshot(self):
        with self.lock:
            jobs = list(self.jobs.values())
        rows = []
        for job in jobs:
            with job.lock:
                rows.append(job.view())
        return rows
