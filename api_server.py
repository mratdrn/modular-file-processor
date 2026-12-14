import logging
import socket
import threading
import uuid

from flask import Flask, Response, render_template, request
from werkzeug.exceptions import HTTPException
from werkzeug.serving import make_server

from config import PROJECT_DIR, prepare, server_parser
from file_transfer import FileHandler
from job_store import Job, JobStore
from processors import OPERATIONS
from protocol import (ServiceError, ThreadedTCPServer, dumps, inside, loads,
                      recv_message, require_fields, send_message, validate_filename)


def process_job(job, store, args):
    try:
        request_id = uuid.uuid4().hex
        with socket.create_connection((args.rpc_host, args.rpc_port), timeout=args.rpc_timeout) as connection:
            send_message(connection, {"request_id": request_id, "job_id": job.job_id,
                                      "operation": job.operation,
                                      "input_file": f"jobs/{job.job_id}/{job.filename}"})
            response = recv_message(connection)
        if response.get("request_id") != request_id or type(response.get("ok")) is not bool:
            raise ServiceError("INVALID_RPC_RESPONSE", "Worker response ID or status is invalid.")
        if not response["ok"]:
            require_fields(response, {"request_id": str, "ok": bool, "error": dict})
            require_fields(response["error"], {"code": str, "message": str})
            raise ServiceError(response["error"]["code"], response["error"]["message"])
        require_fields(response, {"request_id": str, "ok": bool, "result": dict, "report_filename": str})
        if response["report_filename"] != job.operation + ".json":
            raise ServiceError("INVALID_RPC_RESPONSE", "Worker returned an unexpected report filename.")
        directory = args.data_dir / "jobs" / job.job_id
        report = inside(directory / response["report_filename"], directory)
        if loads(report.read_text(encoding="utf-8")) != response["result"]:
            raise ServiceError("INVALID_RPC_RESPONSE", "Worker result and report do not match.")
        with job.lock:
            job.result = response["result"]
            job.report_filename = response["report_filename"]
            job.status = "COMPLETED"
            store.event(job, "processing_completed")
    except Exception as exc:
        if isinstance(exc, ServiceError):
            error = exc.as_dict()
        elif isinstance(exc, OSError):
            error = {"code": "WORKER_UNAVAILABLE", "message": "Worker connection or report access failed or timed out."}
        else:
            error = {"code": "INVALID_RPC_RESPONSE", "message": "Worker returned an invalid response."}
        logging.warning("job_id=%s event=rpc_failure detail=%s", job.job_id, exc)
        with job.lock:
            job.status = "FAILED"
            job.error = error
            store.event(job, "processing_failed")


def create_app(store, args):
    app = Flask(__name__, static_folder=None, template_folder=str(PROJECT_DIR))
    app.config["MAX_CONTENT_LENGTH"] = 64 * 1024
    app.config["TEMPLATES_AUTO_RELOAD"] = True

    def reply(value, status=200):
        return Response(dumps(value), status=status, mimetype="application/json")

    @app.errorhandler(ServiceError)
    def service_error(error):
        return reply({"error": error.as_dict()}, error.http_status)

    @app.errorhandler(HTTPException)
    def http_error(error):
        return reply({"error": {"code": error.name.upper().replace(" ", "_"), "message": error.description}}, error.code)

    @app.errorhandler(Exception)
    def unexpected_error(error):
        logging.exception("event=server_error")
        return reply({"error": {"code": "INTERNAL_ERROR", "message": "Unexpected server error."}}, 500)

    @app.get("/api/operations")
    def operations():
        return reply({"operations": [{"name": name, "extension": spec["extension"], "description": spec["description"]}
                                     for name, spec in OPERATIONS.items()]})

    @app.post("/api/jobs")
    def create_job():
        try:
            if not request.is_json:
                raise ValueError()
            message = loads(request.get_data().decode("utf-8"))
        except (ValueError, UnicodeError, RecursionError):
            raise ServiceError("INVALID_JSON", "Request must contain a valid JSON object.") from None
        if not isinstance(message, dict):
            raise ServiceError("INVALID_JSON", "Request must be a JSON object.")
        require_fields(message, {"operation": str, "filename": str})
        if message["operation"] not in OPERATIONS:
            raise ServiceError("UNKNOWN_OPERATION", "Unknown operation.")
        validate_filename(message["filename"], OPERATIONS[message["operation"]]["extension"])
        job = Job(message["operation"], message["filename"])
        try:
            (args.data_dir / "jobs" / job.job_id).mkdir()
        except OSError:
            raise ServiceError("STORAGE_ERROR", "Could not create the job directory.", 500) from None
        store.add(job)
        return reply({"job_id": job.job_id, "status": "WAITING_FOR_UPLOAD"}, 201)

    @app.get("/api/jobs/<job_id>")
    def get_job(job_id):
        job = store.get(job_id)
        with job.lock:
            return reply({key: getattr(job, key) for key in ("job_id", "operation", "filename", "status", "error")})

    @app.post("/api/jobs/<job_id>/run")
    def run_job(job_id):
        job = store.get(job_id)
        with job.lock:
            if job.status != "READY":
                return reply({"error": {"code": "JOB_NOT_READY", "message": "The job must be READY before processing."},
                              "job_id": job_id, "status": job.status}, 409)
            job.status = "PROCESSING"
            store.event(job, "processing_started")
        threading.Thread(target=process_job, args=(job, store, args), daemon=True).start()
        return reply({"job_id": job_id, "status": "PROCESSING"}, 202)

    @app.get("/api/jobs/<job_id>/result")
    def result(job_id):
        job = store.get(job_id)
        with job.lock:
            payload = {"job_id": job_id, "status": job.status}
            if job.status == "COMPLETED":
                payload.update(result=job.result, report_filename=job.report_filename)
                return reply(payload)
            if job.status == "PROCESSING":
                return reply(payload, 202)
            payload["error"] = job.error if job.status == "FAILED" else {
                "code": "RESULT_NOT_READY", "message": "The job has not been processed."}
            return reply(payload, 422 if job.status == "FAILED" else 409)

    @app.get("/")
    @app.get("/monitor.html")
    def monitor():
        return render_template("monitor.html", ws_port=args.ws_port)

    return app


def main():
    args = server_parser("REST API, TCP file service and WebSocket monitor").parse_args()
    prepare(args, "api")
    store = JobStore()
    try:
        with ThreadedTCPServer((args.bind_host, args.file_port), FileHandler) as transfer:
            transfer.args, transfer.store = args, store
            app = create_app(store, args)
            http = make_server(args.bind_host, args.rest_port, app, threaded=True)
            from monitor import Monitor
            monitor = Monitor(store)
            monitor.start(args.bind_host, args.ws_port)
            store.publish = monitor.publish
            threading.Thread(target=transfer.serve_forever, daemon=True, name="FileListener").start()
            logging.info("event=api_start bind=%s rest=%s file=%s ws=%s rpc_target=%s:%s data_dir=%s",
                         args.bind_host, args.rest_port, args.file_port, args.ws_port,
                         args.rpc_host, args.rpc_port, args.data_dir)
            try:
                http.serve_forever()
            finally:
                http.server_close()
                transfer.shutdown()
    except KeyboardInterrupt:
        logging.info("event=api_stop")
    except OSError as exc:
        logging.error("event=server_error detail=%s", exc)
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
