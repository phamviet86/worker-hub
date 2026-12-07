"""Keep worker descendants from starting another hub."""

import os
import re
import subprocess

HUB_COMMAND = re.compile(r"(?:^|\s)-m\s+hub\.server(?:\s|$)|(?:^|/)worker-hub$")


def process_table():
    result = subprocess.run(
        ["ps", "-axww", "-o", "pid=,ppid=,command="], capture_output=True,
        text=True, errors="replace", timeout=5, check=True,
    )
    processes = {}
    for row in result.stdout.splitlines():
        pid, parent, *command = row.split(maxsplit=2)
        processes[int(pid)] = int(parent), command[0] if command else ""
    return processes


def recursion_status():
    if os.getenv("WORKER_HUB_INSIDE") == "1":
        return "worker-hub serves no tools inside a worker (WORKER_HUB_INSIDE=1).", None
    try:
        processes = process_table()
        pid = os.getppid()
        seen = set()
        while pid > 1:
            if pid in seen:
                raise ValueError("cycle in the process table")
            seen.add(pid)
            pid, command = processes[pid]
            if HUB_COMMAND.search(command):
                return "worker-hub serves no tools because another worker-hub server is an ancestor process.", None
    except (OSError, ValueError, KeyError, subprocess.SubprocessError):
        return None, "Process ancestry could not be read. The recursion guard is using WORKER_HUB_INSIDE alone."
    return None, None
