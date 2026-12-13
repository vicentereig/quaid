"""Restrict tentative handoffs to a single decision or blocker, never a transcript."""
import hashlib
import re

import engine

_CUE = re.compile(
    r"^(?:decision:|blocked(?: by| on|:)|next step:|we (?:chose|decided|kept|rejected)\b"
    r"|i (?:chose|kept|rejected|decided)\b)", re.I,
)


def capture(cwd, source, session, reply):
    if not isinstance(reply, str) or not reply or len(reply) > 65536:
        return
    import hooks
    for line in reply.splitlines():
        note = line.strip(" *-")
        if not _CUE.match(note) or not 12 <= len(note) <= 320:
            continue
        if any(c in note for c in "<>@/\\`") or engine._sanitize(note) != note:
            continue
        if hooks._UNSAFE.search(note) or not note.isprintable():
            continue
        # Both BB and its underlying Codex process may report the same reply.
        key = hashlib.sha256(note.encode()).hexdigest()
        engine.record(cwd, source, session, "handoff", note, key)
        break
