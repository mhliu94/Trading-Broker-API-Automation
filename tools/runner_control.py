#!/usr/bin/env python3
"""Inspect runner health or request graceful stop after its current operation."""
import argparse
from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from common.health import inspect
from common.config import account_journal, load_config, resolve_env
from common.errors import ConfigurationError
from common.journal import encoded
from common.registry import BROKERS

if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action",choices=["status","stop"])
    parser.add_argument("--broker",choices=BROKERS,required=True)
    source=parser.add_mutually_exclusive_group()
    source.add_argument("--state-dir",help="Directory containing the worker state files")
    source.add_argument("--config",help="Use the same account config as consume.py")
    args=parser.parse_args()
    try:
        suffix = ".status.json" if args.action == "status" else ".stop"
        if args.config:
            config, selected = load_config(args.config, args.broker)
            key = "status_file" if args.action == "status" else "stop_file"
            custom = config.get("kafka", {}).get(key)
            path = Path(resolve_env(custom)) if custom else account_journal(args.broker, selected, args.config).with_suffix(suffix)
        else:
            base = Path(args.state_dir) if args.state_dir else Path(__file__).resolve().parents[1] / ".state"
            path = base / (args.broker + suffix)
        if args.action=="status":print(encoded(inspect(path)))
        else:
            path.parent.mkdir(parents=True,exist_ok=True)
            path.touch()
            print(encoded({"status":"stop_requested","broker":args.broker,"note":"Current operation may finish before exit; this does not cancel broker orders."}))
    except (ConfigurationError,OSError,ValueError) as exc:
        print(encoded({"status":"unavailable","error_type":type(exc).__name__}),file=sys.stderr)
        raise SystemExit(2)
