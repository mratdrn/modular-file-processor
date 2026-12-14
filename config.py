import argparse
import logging
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parent
DEFAULT_DATA_DIR = PROJECT_DIR / "data"


def server_parser(description, worker=False):
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--bind-host", default="127.0.0.1")
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    parser.add_argument("--timeout", type=float, default=30.0)
    parser.add_argument("--rpc-port", type=int, default=5002)
    if not worker:
        parser.add_argument("--rpc-timeout", type=float, default=30.0)
        parser.add_argument("--rest-port", type=int, default=5000)
        parser.add_argument("--file-port", type=int, default=5001)
        parser.add_argument("--ws-port", type=int, default=5003)
        parser.add_argument("--rpc-host", default="127.0.0.1")
    return parser


def prepare(args, role):
    args.data_dir = args.data_dir.resolve()
    (args.data_dir / "jobs").mkdir(parents=True, exist_ok=True)
    log_dir = args.data_dir / "logs"
    log_dir.mkdir(exist_ok=True)
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s [%(threadName)s] %(message)s",
                        handlers=[logging.FileHandler(log_dir / f"{role}.log", encoding="utf-8"),
                                  logging.StreamHandler()])
    if args.timeout <= 0 or getattr(args, "rpc_timeout", 30) <= 0:
        raise ValueError("Timeout must be positive.")
