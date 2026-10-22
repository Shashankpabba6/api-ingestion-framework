"""python -m ingest run pipelines/crm.yaml [--stream contacts] [--full-refresh]"""
from __future__ import annotations

import argparse
import logging
import sys

from .config import load
from .runner import make_client, make_destination, run_stream


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="ingest")
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("config")
    r.add_argument("--stream", action="append", help="only these streams (repeatable)")
    r.add_argument("--full-refresh", action="store_true")
    s = sub.add_parser("status")
    s.add_argument("config")
    a = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    cfg = load(a.config)
    dest = make_destination(cfg)
    dest.setup()
    if a.cmd == "status":
        for row in dest.fetchall(f"SELECT stream, cursor_value, updated_at FROM {dest.fq('_ingest_state')} ORDER BY 1"):
            print(" | ".join(map(str, row)))
        return 0

    client = make_client(cfg)
    failed = 0
    for stream in cfg.streams:
        if a.stream and stream.name not in a.stream:
            continue
        try:
            run_stream(cfg, stream, dest, client, full_refresh=a.full_refresh)
        except Exception as e:  # keep going with other streams, report at the end
            logging.getLogger("ingest").error("stream %s failed: %s", stream.name, e)
            failed += 1
    print(f"requests={client.stats['requests']} retries={client.stats['retries']} throttled={client.stats['throttled']}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
