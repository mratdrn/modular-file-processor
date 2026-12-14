import hashlib
import logging
import socketserver
import uuid

from protocol import (CHUNK_SIZE, ServiceError, file_hash, inside, recv_exact,
                      recv_message, require_fields, send_message, validate_size_hash)


class FileHandler(socketserver.BaseRequestHandler):
    def handle(self):
        self.request.settimeout(self.server.args.timeout)
        job_id = None
        action = None
        try:
            message = recv_message(self.request)
            job_id = message.get("job_id")
            action = message.get("action")
            if action == "UPLOAD":
                require_fields(message, {"action": str, "job_id": str, "filename": str, "size": int, "sha256": str})
                self.upload(message)
            elif action == "DOWNLOAD":
                require_fields(message, {"action": str, "job_id": str, "report_filename": str})
                self.download(message)
            else:
                raise ServiceError("INVALID_ACTION", "Action must be UPLOAD or DOWNLOAD.")
        except ServiceError as exc:
            self.reject(job_id, action, exc)
        except OSError as exc:
            logging.warning("job_id=%s event=client_disconnection action=%s detail=%s", job_id, action, exc)
            self.reject(job_id, action, ServiceError("TRANSFER_ERROR", "File transfer failed or timed out."))
        except Exception:
            logging.exception("job_id=%s event=server_error action=%s", job_id, action)
            self.reject(job_id, action, ServiceError("INTERNAL_ERROR", "Unexpected file transfer error."))
        finally:
            logging.info("job_id=%s event=client_disconnection service=file action=%s peer=%s", job_id, action, self.client_address)

    def reject(self, job_id, action, error):
        logging.warning("job_id=%s event=%s_rejection error=%s", job_id, str(action).lower(), error.as_dict())
        try:
            send_message(self.request, {"ok": False, "error": error.as_dict()})
        except OSError:
            pass

    def upload(self, message):
        validate_size_hash(message["size"], message["sha256"])
        job = self.server.store.get(message["job_id"])
        if not job.upload_lock.acquire(blocking=False):
            raise ServiceError("UPLOAD_BUSY", "An upload is already in progress for this job.")
        temporary = None
        try:
            with job.lock:
                if job.status != "WAITING_FOR_UPLOAD":
                    raise ServiceError("INVALID_STATUS", "Job is not waiting for an upload.")
                if message["filename"] != job.filename:
                    raise ServiceError("FILENAME_MISMATCH", "Filename must exactly match the registered basename.")
            directory = self.server.args.data_dir / "jobs" / job.job_id
            target = inside(directory / job.filename, directory)
            temporary = directory / (".upload-" + uuid.uuid4().hex + ".part")
            digest = hashlib.sha256()
            remaining = message["size"]
            with temporary.open("xb") as output:
                while remaining:
                    chunk = recv_exact(self.request, min(CHUNK_SIZE, remaining))
                    output.write(chunk)
                    digest.update(chunk)
                    remaining -= len(chunk)
            if digest.hexdigest() != message["sha256"]:
                raise ServiceError("HASH_MISMATCH", "Uploaded SHA-256 does not match the declared hash.")
            with job.lock:
                temporary.replace(target)
                job.status = "READY"
                logging.info("job_id=%s event=upload_verified size=%s sha256=%s", job.job_id, message["size"], digest.hexdigest())
                self.server.store.event(job, "upload_accepted")
            send_message(self.request, {"ok": True, "job_id": job.job_id, "status": "READY"})
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)
            job.upload_lock.release()

    def download(self, message):
        job = self.server.store.get(message["job_id"])
        with job.lock:
            if job.status != "COMPLETED" or message["report_filename"] != job.report_filename:
                raise ServiceError("REPORT_UNAVAILABLE", "Requested report is not available for this job.")
            report = inside(self.server.args.data_dir / "jobs" / job.job_id / job.report_filename,
                            self.server.args.data_dir / "jobs" / job.job_id)
        size = report.stat().st_size
        digest = file_hash(report)
        send_message(self.request, {"ok": True, "filename": job.report_filename, "size": size, "sha256": digest})
        with report.open("rb") as source:
            while chunk := source.read(CHUNK_SIZE):
                self.request.sendall(chunk)
        logging.info("job_id=%s event=download_sent size=%s sha256=%s", job.job_id, size, digest)
