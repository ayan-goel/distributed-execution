"""Toggle only project enforcement on the fixture's pinned ext4 mount."""

import ctypes
import json
import os
import platform
import re
import sys
from pathlib import Path


class QuotaState(ctypes.Structure):
    # Q_XGETQSTATV v1 includes trailing counters even though only flags are read.
    _fields_ = [("version", ctypes.c_uint8), ("pad", ctypes.c_uint8),
                ("flags", ctypes.c_uint16), ("incore", ctypes.c_uint32),
                ("unused", ctypes.c_uint64 * 19)]


def control(mount, operation):
    path = Path(mount)
    if (sys.platform != "linux" or platform.machine() != "aarch64" or os.geteuid() != 0
            or not re.fullmatch(r"/tmp/dispatch-sweep\.[a-zA-Z0-9]+/fs", str(path))
            or path.resolve() != path or operation not in ("status", "disable", "restore")):
        raise ValueError("requires an owned Linux quota fixture and explicit operation")
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
    try:
        # Refuse an unmounted path: it would target the VM root filesystem.
        if os.fstat(fd).st_dev == path.parent.stat().st_dev or os.fstat(fd).st_uid != 0:
            raise ValueError("fixture mount identity is unavailable")
        libc = ctypes.CDLL(None, use_errno=True)
        # The ARM64 fixture ABI uses syscall 443; libc exposes no wrapper here.
        # Refuse other architectures before invoking any numeric syscall.
        call = libc.syscall
        call.argtypes = [ctypes.c_long, ctypes.c_int, ctypes.c_uint, ctypes.c_int, ctypes.c_void_p]
        call.restype = ctypes.c_long

        def invoke(command, address=None):
            if call(443, fd, (command << 8) | 2, 0, address) != 0:
                raise OSError(ctypes.get_errno(), "fixture project quota operation failed")

        def flags():
            state = QuotaState(version=1)
            if ctypes.sizeof(state) != 160:
                raise ValueError("unsupported quota state layout")
            invoke((ord("X") << 8) + 8, ctypes.byref(state))
            if state.version != 1 or not state.flags & 0x10:
                raise ValueError("project accounting is unavailable")
            return state.flags

        before = flags()
        if operation != "status":
            # Standard quota on/off changes enforcement on quota-inode ext4.
            # Read back accounting and enforcement separately; limits alone lie.
            invoke(0x800003 if operation == "disable" else 0x800002)
        after = flags()
        if operation != "status" and bool(after & 0x20) != (operation == "restore"):
            raise ValueError("kernel project enforcement did not change as requested")
        return {"beforeFlags": before, "flags": after, "accounting": bool(after & 0x10),
                "enforcement": bool(after & 0x20)}
    finally:
        os.close(fd)


if __name__ == "__main__":
    if len(sys.argv) != 3:
        raise SystemExit("usage: quota-enforcement-fixture.py MOUNT status|disable|restore")
    print(json.dumps(control(sys.argv[1], sys.argv[2]), sort_keys=True))
