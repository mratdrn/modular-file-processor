import argparse
import hashlib
import socket
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

from config import PROJECT_DIR
from protocol import (CHUNK_SIZE, MAX_FILE, ServiceError, dumps, file_hash, loads,
                      recv_exact, recv_message, send_message, validate_size_hash)


class Client:
    def __init__(self, rest_url="http://127.0.0.1:5000", file_host="127.0.0.1", file_port=5001, timeout=30):
        self.rest_url = rest_url.rstrip("/")
        self.file_host, self.file_port, self.timeout = file_host, file_port, timeout

    def rest(self, method, path, body=None):
        data = None if body is None else dumps(body).encode("utf-8")
        request = urllib.request.Request(self.rest_url + path, data=data, method=method,
                                         headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                return response.status, loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as error:
            return error.code, loads(error.read().decode("utf-8"))

    def upload(self, job_id, path):
        path = Path(path)
        size = path.stat().st_size
        digest = file_hash(path)
        validate_size_hash(size, digest)
        with socket.create_connection((self.file_host, self.file_port), self.timeout) as connection:
            send_message(connection, {"action": "UPLOAD", "job_id": job_id, "filename": path.name,
                                      "size": size, "sha256": digest})
            with path.open("rb") as source:
                while chunk := source.read(CHUNK_SIZE):
                    connection.sendall(chunk)
            response = recv_message(connection)
        self.check_transfer(response)
        return {**response, "size": size, "sha256": digest, "verification": "Server verified size and SHA-256"}

    @staticmethod
    def check_transfer(response):
        if response.get("ok") is not True:
            error = response.get("error", {})
            raise ServiceError(error.get("code", "TRANSFER_ERROR"), error.get("message", "Transfer failed."))

    def download(self, job_id, report_filename, output):
        output = Path(output)
        output.parent.mkdir(parents=True, exist_ok=True)
        temporary = output.with_name(output.name + ".part")
        try:
            with socket.create_connection((self.file_host, self.file_port), self.timeout) as connection:
                send_message(connection, {"action": "DOWNLOAD", "job_id": job_id, "report_filename": report_filename})
                header = recv_message(connection)
                self.check_transfer(header)
                validate_size_hash(header.get("size"), header.get("sha256"), maximum=MAX_FILE)
                if header.get("filename") != report_filename:
                    raise ServiceError("FILENAME_MISMATCH", "Server returned a different filename.")
                digest = hashlib.sha256()
                remaining = header["size"]
                with temporary.open("wb") as target:
                    while remaining:
                        chunk = recv_exact(connection, min(CHUNK_SIZE, remaining))
                        target.write(chunk)
                        digest.update(chunk)
                        remaining -= len(chunk)
                if digest.hexdigest() != header["sha256"]:
                    raise ServiceError("HASH_MISMATCH", "Downloaded report hash verification failed.")
            temporary.replace(output)
            return {"job_id": job_id, "size": header["size"], "sha256": header["sha256"],
                    "verification": "Size and SHA-256 verified", "output": str(output.resolve())}
        finally:
            temporary.unlink(missing_ok=True)

    def wait_result(self, job_id, wait_seconds=120):
        deadline = time.monotonic() + wait_seconds
        while time.monotonic() < deadline:
            status, result = self.rest("GET", f"/api/jobs/{job_id}/result")
            if status != 202:
                return status, result
            time.sleep(0.1)
        raise ServiceError("WAIT_TIMEOUT", "Job did not finish before the wait timeout.")


def show(value):
    print(dumps(value), flush=True)


def main():
    parser = argparse.ArgumentParser(description="Modular File Processing Service client")
    parser.add_argument("--rest-url", default="http://127.0.0.1:5000")
    parser.add_argument("--file-host", default="127.0.0.1")
    parser.add_argument("--file-port", type=int, default=5001)
    parser.add_argument("--timeout", type=float, default=30)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("operations")
    create = commands.add_parser("create")
    create.add_argument("operation")
    create.add_argument("filename")
    upload = commands.add_parser("upload")
    upload.add_argument("job_id")
    upload.add_argument("path", type=Path)
    for name in ("run", "status", "result"):
        commands.add_parser(name).add_argument("job_id")
    download = commands.add_parser("download")
    download.add_argument("job_id")
    download.add_argument("report_filename")
    download.add_argument("output", type=Path)
    flow = commands.add_parser("flow")
    flow.add_argument("operation", choices=("text_report", "csv_summary"))
    flow.add_argument("path", type=Path)
    flow.add_argument("--output-dir", type=Path, default=PROJECT_DIR / "downloads")
    args = parser.parse_args()
    client = Client(args.rest_url, args.file_host, args.file_port, args.timeout)

    def rest(method, path, body=None):
        status, response = client.rest(method, path, body)
        show({"http_status": status, **response})
        if status >= 400:
            raise SystemExit(1)
        return response

    try:
        if args.command == "operations":
            rest("GET", "/api/operations")
        elif args.command == "create":
            rest("POST", "/api/jobs", {"operation": args.operation, "filename": args.filename})
        elif args.command == "upload":
            show(client.upload(args.job_id, args.path))
        elif args.command in ("run", "status", "result"):
            suffix = "" if args.command == "status" else "/" + args.command
            rest("POST" if args.command == "run" else "GET", f"/api/jobs/{args.job_id}{suffix}")
        elif args.command == "download":
            show(client.download(args.job_id, args.report_filename, args.output))
        else:
            rest("GET", "/api/operations")
            job = rest("POST", "/api/jobs", {"operation": args.operation, "filename": args.path.name})
            job_id = job["job_id"]
            show(client.upload(job_id, args.path))
            rest("POST", f"/api/jobs/{job_id}/run")
            status, result = client.wait_result(job_id)
            show({"http_status": status, **result})
            if status != 200:
                raise SystemExit(1)
            show(client.download(job_id, result["report_filename"], args.output_dir / job_id / result["report_filename"]))
    except (OSError, urllib.error.URLError, ServiceError, ValueError) as error:
        print(f"Error: {error}", file=sys.stderr)
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
