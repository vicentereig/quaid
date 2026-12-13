"""Private per-checkout registration and bounded adapters for Codex and BB."""
import argparse
import hashlib
import io
import json
import os
from pathlib import Path
import shlex
import signal
import sys
import tempfile
import zipfile

HOME = Path(os.environ.get("QUAID_HOME", "~/.local/share/quaid")).expanduser().resolve()
BINARY = Path.home() / ".local/bin/quaid"
EVENTS = ("SessionStart", "UserPromptSubmit", "PostToolUse", "Stop", "Interrupt")
MARKER = b"quaid-memory-v1"


def checkout(cwd):
    if not isinstance(cwd, str) or not os.path.isabs(cwd):
        raise ValueError("An absolute checkout path is required")
    start = Path(cwd).resolve(strict=True)
    for path in (start, *start.parents):
        if (path / ".git").exists():
            return path
    raise ValueError("No Git checkout here")


def registration(root):
    return HOME / "enabled" / hashlib.sha256(os.fsencode(root)).hexdigest()


def registered(root):
    import engine
    path = registration(root)
    if not path.is_file() or path.is_symlink() or path.stat().st_size != 64:
        return False
    return path.read_bytes() == engine.generation(root)


def write(path, data, mode=0o600):
    if path.is_symlink():
        raise ValueError(f"Refusing to replace symlink {path}")
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as tmp:
        name = Path(tmp.name)
        try:
            tmp.write(data)
            tmp.flush()
            name.chmod(mode)
            os.replace(name, path)
        finally:
            name.unlink(missing_ok=True)


def snapshot():
    source = Path(__file__).parent
    if source == BINARY and source.is_file():
        return  # The installed snapshot can register additional checkouts.
    if not source.is_dir():
        raise ValueError("Install from the Quaid source checkout")
    if BINARY.exists():
        if not zipfile.is_zipfile(BINARY):
            raise ValueError(f"Existing executable at {BINARY} is not Quaid")
        with zipfile.ZipFile(BINARY) as old:
            if old.comment != MARKER:
                raise ValueError(f"Unrecognized executable at {BINARY}")
    if any(c.isspace() for c in sys.executable):
        raise ValueError("Install with a Python interpreter path without whitespace")
    buf = io.BytesIO()
    buf.write(f"#!{sys.executable} -I\n".encode())
    with zipfile.ZipFile(buf, "a") as z:
        z.comment = MARKER
        for filename in ("cli.py", "engine.py", "hooks.py", "handoff.py"):
            z.write(source / filename, filename)
        z.writestr("__main__.py", "from cli import main\nmain()\n")
    write(BINARY, buf.getvalue(), 0o700)


def configure(root, install):
    directory = root / ".codex"
    path = directory / "hooks.json"
    if directory.is_symlink() or path.is_symlink():
        raise ValueError("Unsafe hook destination")
    doc = json.loads(path.read_bytes()) if path.exists() else {}
    groups = doc.setdefault("hooks", {})
    def hook_entry(binary):
        command = shlex.join([str(binary), "hook"])
        return {"hooks": [{"type": "command", "command": command, "timeout": 2}]}

    entry = hook_entry(BINARY)
    legacy = hook_entry(BINARY.with_name("quaid-memory"))
    for event in EVENTS:
        handlers = groups.get(event, [])
        if not isinstance(handlers, list):
            raise ValueError(f"Invalid {event} hook list")
        updated = [handler for handler in handlers if handler not in (entry, legacy)]
        if install:
            updated.append(entry)
        if updated:
            groups[event] = updated
        elif event in groups:
            del groups[event]
    if install:
        import engine
        key = engine.generation(root, create=True)
        snapshot()
        write(path, (json.dumps(doc, indent=2) + "\n").encode())
        write(registration(root), key)
        print(f"Enabled Quaid in {root}. Review the commands in Codex /hooks.")
    else:
        registration(root).unlink(missing_ok=True)
        if doc == {"hooks": {}}:
            path.unlink(missing_ok=True)
        elif path.exists():
            write(path, (json.dumps(doc, indent=2) + "\n").encode())
        print(f"Disabled Quaid in {root}. Other checkouts and private history are unchanged.")


def deliver(mode, payload):
    if any(os.environ.get(k) for k in ("GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR")):
        return {}
    root = checkout(payload["cwd"])
    if not registered(root):
        return {}
    if mode == "hook":
        import hooks
        return hooks.handle(payload)
    import engine
    import hooks
    session = payload["session"]
    if not isinstance(session, str) or not hooks.valid_id(session):
        return {}
    if payload["action"] == "recall":
        return {"context": engine.recall(str(root), payload.get("query", ""), session)}
    if payload["action"] == "record" and hooks.valid_id(payload.get("event_id")):
        import handoff
        handoff.capture(str(root), "bb", session, payload.get("text"))
        engine.record(str(root), "bb", session, "idle", "Thread idle.",
                      payload["event_id"])
    return {}


def expired(*_):
    raise TimeoutError()


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(
        prog="quaid", description="Remember why. Shared project memory for BB and Codex.",
        epilog="Run quaid without arguments for a brief from this checkout.",
    )
    parser.add_argument("--version", action="version", version="%(prog)s 0.2.0")
    parser.add_argument("--repo", type=Path, default=Path.cwd(), help="Git checkout (default: current directory)")
    parser.add_argument("command", nargs="?", default="recall",
                        choices=["install", "uninstall", "status", "hook", "bb", "recall"],
                        metavar="{recall,install,status,uninstall}",
                        help="search history, enable memory, check registration or disable memory")
    parser.add_argument("query", nargs="?", default="", help="search terms for recall")
    args = parser.parse_args()
    if args.query and args.command != "recall":
        parser.error("only recall accepts a query")
    if args.command in ("hook", "bb"):
        result = {}
        signal.signal(signal.SIGALRM, expired)
        signal.setitimer(signal.ITIMER_REAL, 1.25)
        try:
            result = deliver(args.command, json.loads(sys.stdin.buffer.read(256 * 1024 + 1)))
        except Exception:
            # Hooks must never block work or echo a malformed payload to stderr.
            pass
        finally:
            signal.setitimer(signal.ITIMER_REAL, 0)
        print(json.dumps(result, ensure_ascii=True))
        return
    try:
        root = checkout(str(args.repo.resolve()))
        if args.command == "status":
            print("registered" if registered(root) else "disabled")
        elif args.command == "recall":
            import engine
            print(engine.recall(str(root), args.query, "manual") or "No matching project history found.")
        else:
            configure(root, args.command == "install")
    except (OSError, ValueError, AttributeError) as exc:
        parser.error(str(exc))
