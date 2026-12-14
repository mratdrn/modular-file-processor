import argparse
import base64
import concurrent.futures
import hashlib
import os
import socket
import struct
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path

from websockets.sync.client import connect

from client import Client
from config import PROJECT_DIR
from protocol import MAX_FILE, dumps, encode_message, loads, recv_message, send_message


def free_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def wait_until(check, timeout=15):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            value = check()
            if value:
                return value
        except (OSError, urllib.error.URLError):
            pass
        time.sleep(0.05)
    raise AssertionError("Timed out waiting for condition")


class Browser:
    def __init__(self, executable, directory):
        self.port = free_port()
        self.output = (directory / "browser-console.log").open("w", encoding="utf-8")
        self.process = subprocess.Popen([str(executable), "--headless=new", "--disable-gpu", "--no-first-run",
                                         "--no-default-browser-check", f"--remote-debugging-port={self.port}",
                                         f"--user-data-dir={PROJECT_DIR / '.test_runtime' / directory.name / 'browser-profile'}", "about:blank"],
                                        stdout=self.output, stderr=self.output, creationflags=subprocess.CREATE_NO_WINDOW)
        self.counter = 0
        self.connection = None
        targets = wait_until(lambda: loads(urllib.request.urlopen(f"http://127.0.0.1:{self.port}/json", timeout=1).read()))
        target = next(target for target in targets if target["type"] == "page")
        self.connection = connect(target["webSocketDebuggerUrl"], max_size=16 * 1024 * 1024)
        self.call("Page.enable")
        self.call("Runtime.enable")
        self.call("Emulation.setDeviceMetricsOverride", {"width": 1440, "height": 1000, "deviceScaleFactor": 1, "mobile": False})

    def call(self, method, params=None):
        self.counter += 1
        request_id = self.counter
        self.connection.send(dumps({"id": request_id, "method": method, "params": params or {}}))
        while True:
            response = loads(self.connection.recv(timeout=10))
            if response.get("id") == request_id:
                assert "error" not in response, response
                return response.get("result", {})

    def evaluate(self, expression):
        response = self.call("Runtime.evaluate", {"expression": expression, "returnByValue": True})
        assert "exceptionDetails" not in response, response
        return response["result"].get("value")

    def state(self):
        return self.evaluate("JSON.stringify({connection:document.getElementById('connection')?.textContent,"
                             "active:document.getElementById('active-count')?.textContent,"
                             "completed:document.getElementById('completed-count')?.textContent,"
                             "failed:document.getElementById('failed-count')?.textContent,"
                             "rows:document.querySelectorAll('#jobs tr').length,"
                             "events:document.getElementById('events')?.textContent})")

    def screenshot(self, path):
        result = self.call("Page.captureScreenshot", {"format": "png", "captureBeyondViewport": True})
        path.write_bytes(base64.b64decode(result["data"]))

    def close(self):
        if self.connection:
            try:
                self.call("Browser.close")
            except Exception:
                pass
            self.connection.close()
        try:
            self.process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.process.terminate()
            self.process.wait(timeout=5)
        self.output.close()


class Checks:
    def __init__(self, directory):
        self.directory = directory
        self.data = directory / "data"
        self.inputs = directory / "inputs"
        self.inputs.mkdir()
        self.output = (directory / "checks.jsonl").open("w", encoding="utf-8")
        self.ports = {name: free_port() for name in ("rest", "file", "rpc", "ws")}
        assert len(set(self.ports.values())) == 4
        self.client = Client(f"http://127.0.0.1:{self.ports['rest']}", file_port=self.ports["file"], timeout=10)
        self.processes = []
        self.streams = []
        self.worker = None

    def record(self, name, **details):
        entry = {"time": datetime.now().isoformat(), "check": name, "outcome": "PASS", **details}
        self.output.write(dumps(entry) + "\n")
        self.output.flush()
        print(dumps(entry), flush=True)

    def spawn(self, name, script, arguments, cwd=None):
        stream = (self.directory / (name + ".console.log")).open("w", encoding="utf-8")
        self.streams.append(stream)
        process = subprocess.Popen([sys.executable, "-X", "utf8", str(PROJECT_DIR / script), *arguments],
                                   cwd=cwd or PROJECT_DIR, stdout=stream, stderr=stream,
                                   creationflags=subprocess.CREATE_NO_WINDOW)
        self.processes.append(process)
        return process

    def start(self):
        self.worker = self.spawn("worker", "rpc_worker.py", ["--rpc-port", str(self.ports["rpc"]),
                                 "--data-dir", str(self.data)], cwd=self.directory)
        self.api = self.spawn("api", "api_server.py", ["--rest-port", str(self.ports["rest"]),
                               "--file-port", str(self.ports["file"]), "--rpc-port", str(self.ports["rpc"]),
                               "--ws-port", str(self.ports["ws"]), "--data-dir", str(self.data),
                               "--timeout", "2", "--rpc-timeout", "8"])
        wait_until(lambda: self.client.rest("GET", "/api/operations")[0] == 200)
        wait_until(lambda: self.data.joinpath("logs/worker.log").exists())
        self.record("servers_started", api_pid=self.api.pid, worker_pid=self.worker.pid, ports=self.ports, data_dir=str(self.data))

    def create(self, operation="text_report", filename="notes.txt"):
        code, response = self.client.rest("POST", "/api/jobs", {"operation": operation, "filename": filename})
        assert code == 201 and response["status"] == "WAITING_FOR_UPLOAD", (code, response)
        return response["job_id"]

    def status(self, job_id):
        return self.client.rest("GET", f"/api/jobs/{job_id}")[1]

    def raw(self, message, content=b"", fragment=False):
        with socket.create_connection(("127.0.0.1", self.ports["file"]), timeout=10) as connection:
            packet = encode_message(message)
            if fragment:
                for byte in packet:
                    connection.sendall(bytes([byte]))
                    time.sleep(0.0002)
                for offset in range(0, len(content), 3):
                    connection.sendall(content[offset:offset + 3])
            else:
                connection.sendall(packet + content)
            return recv_message(connection)

    def upload_bytes(self, job_id, registered_name, content, **changes):
        message = {"action": "UPLOAD", "job_id": job_id, "filename": registered_name,
                   "size": len(content), "sha256": hashlib.sha256(content).hexdigest(), **changes}
        return self.raw(message, content if message["size"] == len(content) else b"")

    def run(self, job_id):
        status, response = self.client.rest("POST", f"/api/jobs/{job_id}/run")
        assert status == 202 and response == {"job_id": job_id, "status": "PROCESSING"}, (status, response)
        return self.client.wait_result(job_id)

    def processed(self, filename, content, operation="text_report", success=True):
        job_id = self.create(operation, filename)
        upload = self.upload_bytes(job_id, filename, content)
        assert upload.get("ok") is True, upload
        code, result = self.run(job_id)
        assert code == (200 if success else 422), result
        assert self.status(job_id)["status"] == ("COMPLETED" if success else "FAILED")
        if not success:
            assert not list((self.data / "jobs" / job_id).glob("*.json"))
            assert not list((self.data / "jobs" / job_id).glob("*.part"))
        return job_id, result

    def basic(self):
        status, operations = self.client.rest("GET", "/api/operations")
        assert status == 200 and {op["name"] for op in operations["operations"]} == {"text_report", "csv_summary"}
        job_id = self.create(filename="Notes.TXT")
        assert self.status(job_id)["error"] is None
        assert self.client.rest("GET", f"/api/jobs/{job_id}/result")[0] == 409
        self.record("job_creation", operations=operations, job=self.status(job_id))
        content = "Merhaba dünya!\r\nİğüş öç\nSon\r".encode()
        response = self.upload_bytes(job_id, "Notes.TXT", content)
        assert response == {"ok": True, "job_id": job_id, "status": "READY"}
        assert (self.data / "jobs" / job_id / "Notes.TXT").read_bytes() == content
        assert self.status(job_id)["status"] == "READY"
        self.record("file_upload", response=response, size=len(content), verified_sha256=hashlib.sha256(content).hexdigest())
        code, result = self.run(job_id)
        assert code == 200 and result["result"] == {"character_count": 28, "word_count": 5, "line_count": 3}, result
        csv_id, csv_result = self.processed("scores.csv", b'score,name\n70,Ayse\n90,"Ali, Can"\n', "csv_summary")
        assert csv_result["result"] == {"data_row_count": 2, "columns": [
            {"name": "score", "value_count": 2, "min": 70, "max": 90, "mean": 80}, {"name": "name", "non_empty_count": 2}]}
        self.record("rpc_processing", text_result=result, csv_result=csv_result, worker_log=str(self.data / "logs/worker.log"))
        for current_id, current_result in ((job_id, result), (csv_id, csv_result)):
            output = self.directory / "downloads" / current_id / current_result["report_filename"]
            transfer = self.client.download(current_id, current_result["report_filename"], output)
            assert loads(output.read_text(encoding="utf-8")) == current_result["result"]
            self.record("report_download", transfer=transfer, matches_rest=True)

    def invalid(self):
        cases = [("unknown_operation", {"operation": "execute", "filename": "x.txt"}),
                 ("extension", {"operation": "text_report", "filename": "x.csv"}),
                 ("field_type", {"operation": [], "filename": "x.txt"}),
                 ("missing_field", {"operation": "text_report"})]
        for name in ("../x.txt", "..\\x.txt", ".", "..", "", "a/b.txt", "CON.txt", "a:stream.txt", "a\x00.txt", "ı" * 128 + ".txt"):
            cases.append(("filename_" + repr(name), {"operation": "text_report", "filename": name}))
        for name, body in cases:
            code, response = self.client.rest("POST", "/api/jobs", body)
            assert code == 400 and set(response["error"]) == {"code", "message"}, response
            self.record("invalid_" + name, http_status=code, response=response)
        for method, path in (("GET", "/api/jobs/unknown"), ("GET", "/api/jobs/unknown/result"),
                             ("POST", "/api/jobs/unknown/run"), ("GET", "/api/missing"),
                             ("GET", "/data/logs/api.log"), ("POST", "/api/operations")):
            code, response = self.client.rest(method, path)
            assert code in (404, 405) and "error" in response
            self.record("invalid_http_error", path=path, http_status=code, response=response)
        request = urllib.request.Request(self.client.rest_url + "/api/jobs", data=b'{bad', headers={"Content-Type": "application/json"})
        try:
            urllib.request.urlopen(request)
            raise AssertionError("Malformed REST JSON accepted")
        except urllib.error.HTTPError as error:
            response = loads(error.read())
            assert error.code == 400 and "error" in response
            self.record("invalid_malformed_rest", response=response)
        job_id = self.create()
        assert self.client.rest("POST", f"/api/jobs/{job_id}/run")[0] == 409
        for changes in ({"size": MAX_FILE + 1}, {"size": -1}, {"size": True}, {"size": "3"},
                        {"sha256": "0" * 64}, {"sha256": "A" * 64}, {"filename": "other.txt"}):
            response = self.upload_bytes(job_id, "notes.txt", b"abc", **changes)
            assert response["ok"] is False and "error" in response
            assert self.status(job_id)["status"] == "WAITING_FOR_UPLOAD"
            assert not list((self.data / "jobs" / job_id).iterdir())
            self.record("invalid_upload_rejection", changes=changes, response=response)
        for packet in (struct.pack("!I", 4) + b'{bad', struct.pack("!I", 65537),
                       struct.pack("!I", 2) + b'[]', struct.pack("!I", 1) + b'\xff'):
            with socket.create_connection(("127.0.0.1", self.ports["file"]), timeout=10) as connection:
                connection.sendall(packet)
                response = recv_message(connection)
                assert response["ok"] is False
                self.record("invalid_bad_tcp", packet_hex=packet.hex(), response=response)
        response = self.raw({"action": "DOWNLOAD", "job_id": job_id, "report_filename": "../api.log"})
        assert response["ok"] is False
        assert self.client.rest("GET", "/api/operations")[0] == 200
        self.record("invalid_service_survival", response=response)

    def edge_cases(self):
        job_id, result = self.processed("empty.txt", b"")
        assert result["result"] == {"character_count": 0, "word_count": 0, "line_count": 0}
        self.record("empty_text", result=result)
        content = b"a" * MAX_FILE
        job_id = self.create(filename="limit.txt")
        response = self.upload_bytes(job_id, "limit.txt", content)
        assert response["ok"] is True and (self.data / "jobs" / job_id / "limit.txt").stat().st_size == MAX_FILE
        self.record("exact_10_MiB", response=response, verified_size=MAX_FILE)
        fragment_id = self.create(filename="fragment.txt")
        data = b"fragmented header and body"
        response = self.raw({"action": "UPLOAD", "job_id": fragment_id, "filename": "fragment.txt", "size": len(data),
                             "sha256": hashlib.sha256(data).hexdigest()}, data, fragment=True)
        assert response["ok"] is True
        self.record("fragmented_framing", response=response)
        for name, content, expected in [
            ("header_only", b"a,b\n", {"data_row_count": 0, "columns": [{"name": "a", "non_empty_count": 0}, {"name": "b", "non_empty_count": 0}]}),
            ("bom_quoted_blank", '\ufeff score , name ,empty\r\n\r\n1.005,"Ali, Can", \r\n,,\r\n'.encode(),
             {"data_row_count": 2, "columns": [{"name": "score", "value_count": 1, "min": loads("1.005"), "max": loads("1.005"), "mean": loads("1.01")},
                                                {"name": "name", "non_empty_count": 1}, {"name": "empty", "non_empty_count": 0}]}),
            ("half_up_mean", b"score\n1.00\n1.01\n", {"data_row_count": 2, "columns": [{"name": "score", "value_count": 2, "min": 1, "max": loads("1.01"), "mean": loads("1.01")}]}),
            ("nonfinite", b"a,b,c\nNaN,Infinity,-Infinity\n", {"data_row_count": 1, "columns": [{"name": name, "non_empty_count": 1} for name in ("a", "b", "c")]}),
        ]:
            _, result = self.processed(name + ".csv", content, "csv_summary")
            assert result["result"] == expected, result
            self.record("csv_" + name, result=result)
        for name, content in [("duplicate", b"a, a\n"), ("empty_header", b"a, \n"), ("short", b"a,b\n1\n"),
                              ("long", b"a,b\n1,2,3\n"), ("empty_csv", b""), ("bad_quote", b'a\n"unclosed\n')]:
            _, result = self.processed(name + ".csv", content, "csv_summary", success=False)
            assert result["error"]["code"] == "INVALID_CSV"
            self.record("csv_rejected_" + name, response=result)
        for operation, filename in (("text_report", "invalid.txt"), ("csv_summary", "invalid.csv")):
            _, result = self.processed(filename, b"\xff\xfe", operation, success=False)
            assert result["error"]["code"] == "INVALID_UTF8"
            self.record("invalid_utf8_" + operation, response=result)
        self.record("unicode_mixed_newlines", verified_in="rpc_processing")
        _, escaped = self.processed("escaped.csv", b'name\n"Ali ""Can"""\n', "csv_summary")
        assert escaped["result"] == {"data_row_count": 1, "columns": [{"name": "name", "non_empty_count": 1}]}
        self.record("csv_escaped_quotes", result=escaped)

    def disconnect_and_races(self):
        job_id = self.create()
        body = b"retry successfully"
        message = {"action": "UPLOAD", "job_id": job_id, "filename": "notes.txt", "size": 100000,
                   "sha256": "0" * 64}
        with socket.create_connection(("127.0.0.1", self.ports["file"]), timeout=10) as connection:
            send_message(connection, message)
            connection.sendall(b"partial" * 100)
            wait_until(lambda: list((self.data / "jobs" / job_id).glob("*.part")))
        wait_until(lambda: not list((self.data / "jobs" / job_id).iterdir()))
        assert self.status(job_id)["status"] == "WAITING_FOR_UPLOAD"
        log = (self.data / "logs/api.log").read_text(encoding="utf-8")
        assert any(job_id in line and "DISCONNECTED" in line for line in log.splitlines())
        response = self.upload_bytes(job_id, "notes.txt", body)
        assert response["ok"] is True
        self.record("upload_interruption_retry", job_id=job_id, partial_removed=True, before_retry="WAITING_FOR_UPLOAD", retry=response)
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            responses = list(pool.map(lambda _: self.client.rest("POST", f"/api/jobs/{job_id}/run"), range(2)))
        assert sorted(code for code, _ in responses) == [202, 409], responses
        assert self.client.wait_result(job_id)[0] == 200
        assert self.client.rest("POST", f"/api/jobs/{job_id}/run")[0] == 409
        self.record("atomic_and_repeated_run", responses=responses)

        job_id = self.create()
        message.update(job_id=job_id, size=len(body), sha256=hashlib.sha256(body).hexdigest())
        with socket.create_connection(("127.0.0.1", self.ports["file"]), timeout=10) as first:
            send_message(first, message)
            first.sendall(body[:1])
            wait_until(lambda: list((self.data / "jobs" / job_id).glob("*.part")))
            rejected = self.raw(message)
            assert rejected["ok"] is False and rejected["error"]["code"] == "UPLOAD_BUSY"
            first.sendall(body[1:])
            assert recv_message(first)["ok"] is True
        assert (self.data / "jobs" / job_id / "notes.txt").read_bytes() == body
        self.record("simultaneous_upload", rejection=rejected, isolated_content=True)

        job_id = self.create()
        with socket.create_connection(("127.0.0.1", self.ports["file"]), timeout=10) as slow:
            send_message(slow, {**message, "job_id": job_id})
            assert self.client.rest("GET", "/api/operations")[0] == 200
            response = recv_message(slow)
            assert response["ok"] is False
        assert not list((self.data / "jobs" / job_id).iterdir())
        assert self.status(job_id)["status"] == "WAITING_FOR_UPLOAD"
        self.record("upload_timeout", response=response, api_available=True)

        for packet in (b'\x00\x00', struct.pack('!I', 20) + b'{"short":'):
            with socket.create_connection(("127.0.0.1", self.ports["file"]), timeout=10) as short:
                short.sendall(packet)
                short.shutdown(socket.SHUT_WR)
                response = recv_message(short)
                assert response["ok"] is False and response["error"]["code"] == "DISCONNECTED"
            self.record("truncated_control", packet_hex=packet.hex(), response=response)

    def concurrent_clients(self):
        inputs = []
        for index in range(2):
            path = self.inputs / f"concurrent{index}.csv"
            row = f"{index + 1}.005,client{index}\n".encode()
            path.write_bytes(b"score,name\n" + row * 250000)
            assert path.stat().st_size < MAX_FILE
            inputs.append(path)
        processes = [self.spawn(f"client{index + 1}", "client.py", ["--rest-url", self.client.rest_url,
                                  "--file-port", str(self.ports["file"]), "flow", "csv_summary", str(path),
                                  "--output-dir", str(self.directory / "cli-downloads")]) for index, path in enumerate(inputs)]
        wait_until(lambda: all('"status": "PROCESSING"' in
                              (self.directory / f"client{index + 1}.console.log").read_text(encoding="utf-8")
                              for index in range(2)))
        observed_processing = False
        for index, path in enumerate(inputs):
            console = self.directory / f"client{index + 1}.console.log"
            messages = [loads(line) for line in console.read_text(encoding="utf-8").splitlines() if line.startswith('{')]
            created = next((message for message in messages if message.get("http_status") == 201), None)
            if created:
                code, state = self.client.rest("GET", f"/api/jobs/{created['job_id']}/result")
                if code == 202:
                    assert state == {"job_id": created["job_id"], "status": "PROCESSING"}
                    observed_processing = True
                    self.record("processing_result_shape", response=state)
        assert observed_processing, "Concurrent work finished before a PROCESSING response could be observed"
        for process in processes:
            assert process.wait(timeout=30) == 0
        jobs = []
        for index, path in enumerate(inputs):
            lines = (self.directory / f"client{index + 1}.console.log").read_text(encoding="utf-8").splitlines()
            messages = [loads(line) for line in lines]
            job_id = next(message["job_id"] for message in messages if message.get("http_status") == 201)
            assert messages[-1]["verification"] == "Size and SHA-256 verified"
            jobs.append((job_id, path))
        results = [self.client.wait_result(job_id)[1] for job_id, _ in jobs]
        for index, result in enumerate(results):
            assert result["status"] == "COMPLETED" and result["result"]["data_row_count"] == 250000, result
            assert result["result"]["columns"][0]["min"] == loads(f"{index + 1}.005")
            output = self.directory / "downloads" / jobs[index][0] / "csv_summary.json"
            self.client.download(jobs[index][0], "csv_summary.json", output)
            assert loads(output.read_bytes()) == result["result"]
        lines = (self.data / "logs/worker.log").read_text(encoding="utf-8").splitlines()
        intervals = []
        relevant = []
        for job_id, _ in jobs:
            start = next(line for line in lines if job_id in line and "event=processing_start " in line)
            end = next(line for line in lines if job_id in line and "event=processing_complete " in line)
            intervals.append((start[:23], end[:23]))
            relevant.extend((start, end))
        assert max(item[0] for item in intervals) < min(item[1] for item in intervals), intervals
        (self.directory / "worker-overlap.log").write_text("\n".join(sorted(relevant)) + "\n", encoding="utf-8")
        self.record("concurrent_clients", client_pids=[process.pid for process in processes], intervals=intervals,
                    overlapping=True, results=results, separate_job_directories=[str(self.data / "jobs" / job_id) for job_id, _ in jobs])

    def rpc_invalid(self):
        job_id = self.create()
        for operation, input_file in (("text_report", "../outside.txt"), ("text_report", "jobs/" + "0" * 32 + "/notes.txt"),
                                      ("text_report", str((self.directory / "outside.txt").resolve())),
                                      ("os.system", f"jobs/{job_id}/notes.txt")):
            with socket.create_connection(("127.0.0.1", self.ports["rpc"]), timeout=10) as connection:
                send_message(connection, {"request_id": "path-test", "job_id": job_id, "operation": operation, "input_file": input_file})
                response = recv_message(connection)
            assert response["ok"] is False and response["request_id"] == "path-test"
            self.record("rpc_path_allowlist", input_file=input_file, operation=operation, response=response)

    def monitor(self, browser_path):
        if not browser_path:
            self.output.write(dumps({"check": "monitor_browser", "outcome": "NOT_VERIFIED", "reason": "No browser supplied"}) + "\n")
            return
        browser = Browser(browser_path, self.directory)
        try:
            browser.call("Page.navigate", {"url": self.client.rest_url + "/monitor.html"})
            wait_until(lambda: loads(browser.state()).get("connection") == "WebSocket connected")
            before = loads(browser.state())
            assert int(before["completed"]) > 0 and int(before["failed"]) > 0 and int(before["active"]) > 0
            assert before["rows"] == sum(int(before[key]) for key in ("active", "completed", "failed"))
            browser.screenshot(self.directory / "monitor-initial.png")
            job_id = self.create(filename="browser.txt")
            wait_until(lambda: int(loads(browser.state())["active"]) == int(before["active"]) + 1)
            assert self.upload_bytes(job_id, "browser.txt", b"browser live event")["ok"] is True
            assert self.run(job_id)[0] == 200
            wait_until(lambda: int(loads(browser.state())["completed"]) == int(before["completed"]) + 1)
            failed_id, _ = self.processed("browser-invalid.txt", b"\xff", success=False)
            wait_until(lambda: int(loads(browser.state())["failed"]) == int(before["failed"]) + 1)
            after = loads(browser.state())
            assert after["active"] == before["active"] and job_id in after["events"] and failed_id in after["events"]
            assert "WAITING_FOR_UPLOAD" in after["events"] and "READY" in after["events"] and "PROCESSING" in after["events"]
            browser.screenshot(self.directory / "monitor-live.png")
            target = browser.call("Target.createTarget", {"url": self.client.rest_url + "/monitor.html"})
            browser.call("Target.closeTarget", {"targetId": target["targetId"]})
            self.record("monitor_browser_live", browser_version=browser.call("Browser.getVersion"), before=before, after=after,
                        screenshots=["monitor-initial.png", "monitor-live.png"], no_manual_refresh=True)
        finally:
            browser.close()
        job_id, result = self.processed("after-browser.txt", b"services remain available")
        transfer = self.client.download(job_id, result["report_filename"], self.directory / "downloads/after-browser.json")
        self.record("monitor_after_browser_closed", rest_and_rpc_result=result, tcp_download=transfer)

    def worker_down(self):
        self.worker.terminate()
        self.worker.wait(timeout=10)
        _, result = self.processed("worker-down.txt", b"worker unavailable", success=False)
        assert result["error"]["code"] == "WORKER_UNAVAILABLE", result
        self.record("worker_unavailable", result=result)

    def invalid_worker_responses(self):
        for mode in ("wrong_id", "invalid_result", "timeout"):
            job_id = self.create(filename="invalid-rpc.txt")
            assert self.upload_bytes(job_id, "invalid-rpc.txt", b"rpc validation")["ok"]
            failures = []
            with socket.socket() as listener:
                listener.bind(("127.0.0.1", self.ports["rpc"]))
                listener.listen(1)
                listener.settimeout(10)

                def fake_worker():
                    try:
                        connection, _ = listener.accept()
                        with connection:
                            connection.settimeout(15)
                            message = recv_message(connection)
                            if mode == "wrong_id":
                                send_message(connection, {"request_id": "wrong", "ok": True, "result": {}, "report_filename": "text_report.json"})
                            elif mode == "invalid_result":
                                send_message(connection, {"request_id": message["request_id"], "ok": True, "result": [], "report_filename": "text_report.json"})
                            else:
                                assert connection.recv(1) == b""
                    except Exception as error:
                        failures.append(repr(error))

                thread = threading.Thread(target=fake_worker, daemon=True)
                thread.start()
                old_timeout = self.client.timeout
                self.client.timeout = 10
                code, response = self.run(job_id)
                self.client.timeout = old_timeout
                thread.join(10)
                assert not thread.is_alive() and not failures, failures
            assert code == 422 and self.status(job_id)["status"] == "FAILED"
            if mode == "wrong_id":
                assert response["error"]["code"] == "INVALID_RPC_RESPONSE", response
            if mode == "timeout":
                assert response["error"]["code"] == "WORKER_UNAVAILABLE", response
            self.record("rpc_response_" + mode, response=response)

    def close(self):
        for process in reversed(self.processes):
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=10)
        for stream in self.streams:
            stream.close()
        self.output.close()


def main():
    parser = argparse.ArgumentParser(description="Run real integration checks on unused ports")
    parser.add_argument("--browser", type=Path)
    args = parser.parse_args()
    directory = PROJECT_DIR / ".test_runs" / datetime.now().strftime("run_%Y%m%d_%H%M%S")
    directory.mkdir(parents=True)
    checks = Checks(directory)
    try:
        checks.start()
        checks.basic()
        checks.invalid()
        checks.edge_cases()
        checks.disconnect_and_races()
        checks.concurrent_clients()
        checks.rpc_invalid()
        checks.monitor(args.browser)
        checks.worker_down()
        checks.invalid_worker_responses()
        checks.record("suite_complete", python=sys.version)
    except Exception as error:
        checks.output.write(dumps({"check": "suite", "outcome": "FAIL", "error": repr(error)}) + "\n")
        raise
    finally:
        checks.close()
        print("Test run output:", directory, flush=True)


if __name__ == "__main__":
    main()
