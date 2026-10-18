"""Guard the privileged fixture against targeting any unrelated filesystem."""

import contextlib
from pathlib import Path
import runpy
import types
import unittest
from unittest.mock import patch

fixture = types.SimpleNamespace(**runpy.run_path(str(Path(__file__).with_name("quota-enforcement-fixture.py"))))
MOUNT = Path("/tmp/dispatch-sweep.guard/fs")


class GuardTests(unittest.TestCase):
    def setUp(self):
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        stack.enter_context(patch.object(fixture.sys, "platform", "linux"))
        stack.enter_context(patch.object(fixture.platform, "machine", return_value="aarch64"))
        stack.enter_context(patch.object(fixture.os, "geteuid", return_value=0))
        self.open = stack.enter_context(patch.object(fixture.os, "open", side_effect=AssertionError("unexpected filesystem access")))

    def test_unrelated_paths_and_operations_never_open_a_descriptor(self):
        for mount, operation in [("/", "disable"), ("/tmp/not-owned/fs", "restore"),
                                 (str(MOUNT), "delete"), (str(MOUNT), "")]:
            with self.subTest(mount=mount, operation=operation), self.assertRaises(ValueError):
                fixture.control(mount, operation)
        self.open.assert_not_called()

    def test_wrong_platform_architecture_and_privilege_never_open(self):
        for target, attribute, value in [(fixture.sys, "platform", "darwin"),
                                         (fixture.platform, "machine", lambda: "x86_64"),
                                         (fixture.os, "geteuid", lambda: 1000)]:
            with self.subTest(attribute=attribute), patch.object(target, attribute, value), self.assertRaises(ValueError):
                fixture.control(str(MOUNT), "disable")
        self.open.assert_not_called()

    def test_replaced_or_aliased_mount_path_never_opens(self):
        with patch.object(Path, "resolve", return_value=Path("/elsewhere")), self.assertRaises(ValueError):
            fixture.control(str(MOUNT), "disable")
        self.open.assert_not_called()

    def test_unmounted_or_unowned_descriptor_never_calls_kernel_quota(self):
        for device, owner in [(1, 0), (2, 1000)]:
            with self.subTest(device=device, owner=owner), patch.object(Path, "resolve", return_value=MOUNT), \
                    patch.object(Path, "stat", return_value=types.SimpleNamespace(st_dev=1)), \
                    patch.object(fixture.os, "open", return_value=123), \
                    patch.object(fixture.os, "fstat", return_value=types.SimpleNamespace(st_dev=device, st_uid=owner)), \
                    patch.object(fixture.os, "close") as close, \
                    patch.object(fixture.ctypes, "CDLL") as libc, self.assertRaises(ValueError):
                fixture.control(str(MOUNT), "disable")
            close.assert_called_once_with(123)
            libc.assert_not_called()


if __name__ == "__main__":
    unittest.main()
