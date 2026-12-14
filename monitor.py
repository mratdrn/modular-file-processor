import asyncio
import logging
import threading

from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

from protocol import dumps


class Monitor:
    def __init__(self, store):
        self.store = store
        self.loop = None
        self.clients = set()
        self.ready = threading.Event()
        self.start_error = None

    def publish(self, event):
        if self.loop and not self.loop.is_closed():
            self.loop.call_soon_threadsafe(self.enqueue, dumps(event))

    def enqueue(self, message):
        for queue in list(self.clients):
            if queue.full():
                self.clients.discard(queue)
                while not queue.empty():
                    queue.get_nowait()
                queue.put_nowait(None)
            else:
                queue.put_nowait(message)

    async def handler(self, websocket):
        queue = asyncio.Queue(maxsize=128)
        self.clients.add(queue)
        logging.info("event=monitor_connected peer=%s", websocket.remote_address)
        try:
            snapshot = await asyncio.to_thread(self.store.snapshot)
            await asyncio.wait_for(websocket.send(dumps({"event": "snapshot", "jobs": snapshot})), 2)
            while True:
                pending = asyncio.create_task(queue.get())
                closed = asyncio.create_task(websocket.wait_closed())
                try:
                    done, _ = await asyncio.wait((pending, closed), return_when=asyncio.FIRST_COMPLETED)
                    if closed in done or pending.result() is None:
                        break
                    await asyncio.wait_for(websocket.send(pending.result()), 2)
                finally:
                    pending.cancel()
                    closed.cancel()
                    await asyncio.gather(pending, closed, return_exceptions=True)
        except (ConnectionClosed, TimeoutError):
            pass
        except Exception:
            logging.exception("event=monitor_error")
        finally:
            self.clients.discard(queue)
            logging.info("event=client_disconnection service=monitor peer=%s", websocket.remote_address)

    async def run(self, host, port):
        self.loop = asyncio.get_running_loop()
        try:
            async with serve(self.handler, host, port, max_size=65536, max_queue=4, close_timeout=1,
                             write_limit=16384):
                self.ready.set()
                await asyncio.Future()
        except OSError as error:
            self.start_error = error
            self.ready.set()

    def start(self, host, port):
        threading.Thread(target=lambda: asyncio.run(self.run(host, port)), daemon=True, name="MonitorListener").start()
        if not self.ready.wait(10):
            raise OSError("WebSocket listener did not start.")
        if self.start_error:
            raise self.start_error
