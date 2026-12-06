"""``clusterio run [APP]``: start a node, then run an app on it."""

from __future__ import annotations

import argparse
import importlib
import importlib.util
import os
import signal
import sys
import threading
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from . import cluster, kubernetes


def load(app: str) -> Callable[[], Any]:
    """``module:function`` or ``path/to/file.py:function``; the function defaults to ``main``."""
    target, _, name = app.partition(":")
    path = None
    if target.endswith(".py"):
        path = Path(target).resolve()
        sys.path.insert(0, str(path.parent))
        target = path.stem
    else:
        sys.path.insert(0, os.getcwd())
    module = importlib.import_module(target)
    if path is not None and Path(getattr(module, "__file__", "") or "").resolve() != path:
        raise SystemExit(
            f"clusterio: {path.name} has the name of the module {target!r}, which is imported instead; rename it"
        )
    fn = getattr(module, name or "main", None)
    if not callable(fn):
        raise SystemExit(f"clusterio: {target} has no function {name or 'main'!r}")
    return fn  # type: ignore[no-any-return]


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="clusterio", description="Run clusterio nodes and apps.")
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="start a node, then call APP's function on it")
    run.add_argument("app", nargs="?", help="module:function or file.py:function (default function: main)")
    run.add_argument("--node", help="this node's name (CLUSTERIO_NODE)")
    run.add_argument("--peers", help="every node: a=host:port,b=host:port (CLUSTERIO_PEERS)")
    run.add_argument("--data", help="directory for this node's database (CLUSTERIO_DATA)")
    run.add_argument(
        "--join", action="store_true", help="join a running cluster, once a member adds this node (CLUSTERIO_JOIN)"
    )
    parser.epilog = "Arguments after -- go to APP, in its sys.argv: clusterio run app.py:main -- --verbose"
    argv = list(sys.argv[1:] if argv is None else argv)
    rest = argv[argv.index("--") + 1 :] if "--" in argv else []
    args = parser.parse_args(argv[: argv.index("--")] if "--" in argv else argv)

    for option, variable in (("node", "CLUSTERIO_NODE"), ("peers", "CLUSTERIO_PEERS"), ("data", "CLUSTERIO_DATA")):
        if getattr(args, option):
            os.environ[variable] = getattr(args, option)
    if args.join:
        os.environ["CLUSTERIO_JOIN"] = "1"
    sts = kubernetes.from_environment()
    if sts is not None:  # the Helm chart's: peers and joining from the pod's place in its StatefulSet
        kubernetes.configure(sts)
    if threading.current_thread() is threading.main_thread():  # as Ctrl-C: close the node, as Kubernetes stops one
        previous = signal.signal(signal.SIGTERM, _stop)
    # The app first: its transactions must be found before the node applies entries that call them, which a
    # node restarting after a crash may do as it starts.
    app = load(args.app) if args.app else None
    try:
        node = cluster.default()
    except (ValueError, RuntimeError, OSError) as e:  # its configuration or its data: say which, without a trace
        raise SystemExit(f"clusterio: {e}") from None
    except KeyboardInterrupt:  # stopped as it started: nothing written yet waits on it
        if threading.current_thread() is threading.main_thread():
            signal.signal(signal.SIGTERM, previous)
        return 0
    print(f"clusterio: node {node.node} of {','.join(sorted(node.peers))}, data in {node.data}", file=sys.stderr)
    scaler = kubernetes.Scaler(node, sts).start() if sts is not None else None
    try:
        if app is not None:
            sys.argv = [args.app, *rest]
            result = app()
            return result if isinstance(result, int) else 0
        threading.Event().wait()
    except KeyboardInterrupt:
        pass
    finally:
        if scaler is not None:
            scaler.stop()
            if scaler.leave():
                print(f"clusterio: node {node.node} left the cluster: its StatefulSet was scaled down", file=sys.stderr)
        node.close()
        if threading.current_thread() is threading.main_thread():
            signal.signal(signal.SIGTERM, previous)
    return 0


def _stop(signum: int, frame: object) -> None:
    raise KeyboardInterrupt


if __name__ == "__main__":
    sys.exit(main())
