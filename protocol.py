import hashlib
import re
import socketserver
import struct
from pathlib import Path

import simplejson as json

MAX_CONTROL = 64 * 1024
MAX_FILE = 10 * 1024 * 1024
CHUNK_SIZE = 64 * 1024


class ServiceError(Exception):
    def __init__(self, code, message, http_status=400):
        super().__init__(message)
        self.code = code
        self.message = message
        self.http_status = http_status

    def as_dict(self):
        return {"code": self.code, "message": self.message}


def dumps(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False, use_decimal=True)


def loads(value):
    return json.loads(value, use_decimal=True, allow_nan=False)


def recv_exact(sock, size):
    data = bytearray()
    while len(data) < size:
        chunk = sock.recv(min(CHUNK_SIZE, size - len(data)))
        if not chunk:
            raise ServiceError("DISCONNECTED", "Connection closed before all bytes arrived.")
        data.extend(chunk)
    return bytes(data)


def encode_message(message):
    body = dumps(message).encode("utf-8")
    if len(body) > MAX_CONTROL:
        raise ServiceError("MESSAGE_TOO_LARGE", "Control message exceeds 64 KiB.")
    return struct.pack("!I", len(body)) + body


def send_message(sock, message):
    sock.sendall(encode_message(message))


def recv_message(sock):
    size = struct.unpack("!I", recv_exact(sock, 4))[0]
    if not 0 < size <= MAX_CONTROL:
        raise ServiceError("INVALID_LENGTH", "Control message must contain 1 to 65536 bytes.")
    try:
        value = loads(recv_exact(sock, size).decode("utf-8"))
    except (ValueError, UnicodeError, RecursionError):
        raise ServiceError("INVALID_JSON", "Control message must contain valid UTF-8 JSON.") from None
    if not isinstance(value, dict):
        raise ServiceError("INVALID_MESSAGE", "Control message must be a JSON object.")
    return value


def require_fields(message, fields):
    if set(message) != set(fields):
        raise ServiceError("INVALID_FIELDS", "Required fields: " + ", ".join(fields))
    for name, kind in fields.items():
        if type(message[name]) is not kind:
            raise ServiceError("INVALID_FIELD", f"Invalid type for {name}.")


def validate_job_id(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{32}", value):
        raise ServiceError("INVALID_JOB_ID", "Invalid job ID.")
    return value


def validate_filename(name, extension=None):
    if not isinstance(name, str):
        raise ServiceError("INVALID_FILENAME", "Filename must be a string.")
    try:
        valid_length = 1 <= len(name.encode("utf-8")) <= 255
    except UnicodeError:
        valid_length = False
    if (not valid_length or name in (".", "..") or any(c in name for c in '/\\<>:"|?*')
            or any(ord(c) < 32 for c in name) or name.endswith((".", " "))
            or re.fullmatch(r"(?i:CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9])", name.split(".")[0])):
        raise ServiceError("INVALID_FILENAME", "Use a valid basename of 1 to 255 UTF-8 bytes.")
    if extension and Path(name).suffix.lower() != extension:
        raise ServiceError("INVALID_EXTENSION", f"Expected {extension} input file.")
    return name


def validate_size_hash(size, digest, maximum=MAX_FILE):
    if type(size) is not int or not 0 <= size <= maximum:
        raise ServiceError("INVALID_SIZE", f"Size must be an integer between 0 and {maximum} bytes.")
    if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise ServiceError("INVALID_HASH", "SHA-256 must contain 64 lowercase hexadecimal characters.")


def file_hash(path):
    digest = hashlib.sha256()
    with open(path, "rb") as source:
        while chunk := source.read(CHUNK_SIZE):
            digest.update(chunk)
    return digest.hexdigest()


def inside(path, directory):
    resolved = Path(path).resolve()
    if not resolved.is_relative_to(Path(directory).resolve()):
        raise ServiceError("INVALID_PATH", "Path must stay inside the job directory.")
    return resolved


class ThreadedTCPServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    daemon_threads = True
    allow_reuse_address = False
