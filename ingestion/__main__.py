import argparse
import json
import logging
import os

from dotenv import load_dotenv

from . import BATCHES, ROOT, generate_batches, upload_batch


def main():
    load_dotenv(ROOT / ".env")
    parser = argparse.ArgumentParser(description="Generate and publish Olist batches")
    parser.add_argument("--output", default=os.getenv("BATCH_DIR", "data/batches"))
    commands = parser.add_subparsers(dest="command", required=True)
    generate = commands.add_parser("generate")
    generate.add_argument("--raw", default=os.getenv("RAW_DATA_DIR", "data/raw"))
    generate.add_argument("--seed", type=int, default=os.getenv("BATCH_SEED", "42"))
    commands.add_parser("upload").add_argument("batch_id", choices=BATCHES)
    commands.add_parser("replay")
    args = parser.parse_args()
    output = ROOT / args.output
    if args.command == "generate":
        generate_batches(ROOT / args.raw, args.seed, output)
    else:
        batch_id = "batch_002" if args.command == "replay" else args.batch_id
        upload_batch(output / batch_id, batch_id)


if __name__ == "__main__":
    logging.basicConfig(level=logging.WARNING, format="%(message)s")
    logging.getLogger("ingestion").setLevel(logging.INFO)
    try:
        main()
    except Exception as exc:
        logging.error(json.dumps(dict(event="failed", error=type(exc).__name__,
                                      detail=str(exc) if isinstance(exc, (ValueError, OSError)) else None)))
        raise SystemExit(1)
