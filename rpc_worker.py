import logging
import socketserver
import uuid
from pathlib import Path

from config import prepare, server_parser
from processors import OPERATIONS
from protocol import (ServiceError, ThreadedTCPServer, dumps, encode_message, inside,
                      recv_message, require_fields, send_message, validate_filename, validate_job_id)


class WorkerHandler(socketserver.BaseRequestHandler):
    def handle(self):
        self.request.settimeout(self.server.args.timeout)
        request_id = None
        job_id = None
        temporary = None
        try:
            message = recv_message(self.request)
            request_id = message.get("request_id") if isinstance(message.get("request_id"), str) else None
            require_fields(message, {"request_id": str, "job_id": str, "operation": str, "input_file": str})
            if not request_id or len(request_id) > 128:
                raise ServiceError("INVALID_REQUEST_ID", "Request ID must contain 1 to 128 characters.")
            job_id = validate_job_id(message["job_id"])
            operation = message["operation"]
            if operation not in OPERATIONS:
                raise ServiceError("UNKNOWN_OPERATION", "Operation is not approved.")
            directory = inside(self.server.args.data_dir / "jobs" / job_id, self.server.args.data_dir / "jobs")
            relative = Path(message["input_file"])
            if relative.is_absolute() or relative.drive:
                raise ServiceError("INVALID_PATH", "Input path must be relative to DATA_DIR.")
            source = inside(self.server.args.data_dir / relative, directory)
            validate_filename(source.name, OPERATIONS[operation]["extension"])
            if not source.is_file():
                raise ServiceError("INPUT_NOT_FOUND", "Input file is unavailable.")
            logging.info("job_id=%s request_id=%s event=processing_start operation=%s", job_id, request_id, operation)
            result = OPERATIONS[operation]["process"](source)
            report_filename = operation + ".json"
            report = inside(directory / report_filename, directory)
            temporary = directory / (".report-" + uuid.uuid4().hex + ".part")
            response = {"request_id": request_id, "ok": True, "result": result, "report_filename": report_filename}
            packet = encode_message(response)
            temporary.write_text(dumps(result), encoding="utf-8")
            temporary.replace(report)
            logging.info("job_id=%s request_id=%s event=processing_complete result=%s", job_id, request_id, dumps(result))
            self.request.sendall(packet)
        except ServiceError as exc:
            self.reject(request_id, job_id, exc)
        except (OSError, ValueError) as exc:
            logging.warning("job_id=%s event=worker_error detail=%s", job_id, exc)
            self.reject(request_id, job_id, ServiceError("WORKER_ERROR", "Worker could not read, process or send the file."))
        except Exception:
            logging.exception("job_id=%s event=server_error", job_id)
            self.reject(request_id, job_id, ServiceError("INTERNAL_ERROR", "Unexpected worker error."))
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)

    def reject(self, request_id, job_id, error):
        logging.warning("job_id=%s request_id=%s event=processing_failure error=%s", job_id, request_id, error.as_dict())
        try:
            send_message(self.request, {"request_id": request_id, "ok": False, "error": error.as_dict()})
        except OSError:
            logging.info("job_id=%s event=client_disconnection", job_id)


def main():
    args = server_parser("TCP RPC processing worker", worker=True).parse_args()
    prepare(args, "worker")
    try:
        with ThreadedTCPServer((args.bind_host, args.rpc_port), WorkerHandler) as server:
            server.args = args
            logging.info("event=worker_start bind=%s:%s data_dir=%s", args.bind_host, args.rpc_port, args.data_dir)
            server.serve_forever()
    except KeyboardInterrupt:
        logging.info("event=worker_stop")
    except OSError as exc:
        logging.error("event=server_error detail=%s", exc)
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
