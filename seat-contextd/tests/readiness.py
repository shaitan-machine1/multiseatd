#!/usr/bin/env python3
"""Run under a private mount/user/PID/network namespace with a disposable /run."""
import os
from pathlib import Path
import select
import socket
import subprocess
import sys
import tempfile


def main(binary):
    if os.geteuid() != 0 or not os.path.ismount('/run'):
        sys.exit('requires namespace root with a disposable /run mount')
    with tempfile.TemporaryDirectory(dir='/run', prefix='context-ready-') as tmp:
        root = Path(tmp)
        manifests = root / 'manifests'
        manifests.mkdir(mode=0o700)
        bus = subprocess.Popen(
            ['dbus-daemon', '--session', '--nofork', '--print-address=1',
             '--address=unix:path=' + str(root / 'bus')],
            stdout=subprocess.PIPE, text=True,
        )
        try:
            address = bus.stdout.readline().strip()
            assert address.startswith('unix:path=' + str(root))

            def spawn():
                read, write = os.pipe()
                child = subprocess.Popen(
                    [binary, '--bus-address', address, '--manifest-directory',
                     str(manifests), '--lock-file', str(root / 'lock'),
                     '--ready-fd', str(write)],
                    pass_fds=(write,), stderr=subprocess.PIPE,
                )
                os.close(write)
                return child, read

            def stop(child, read):
                if child.poll() is None:
                    child.terminate()
                try:
                    child.communicate(timeout=5)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.communicate()
                    raise
                finally:
                    os.close(read)

            def wait_bytes(read, value):
                assert select.select([read], [], [], 5)[0], 'notification did not arrive'
                assert os.read(read, 100) == value
                assert os.read(read, 100) == b''

            first = root / 'first.sock'
            second = root / 'second.sock'
            (manifests / 'first').write_text(str(first) + '\n')
            (manifests / 'second').write_text(str(second) + '\n')
            with socket.socket(socket.AF_UNIX) as a, socket.socket(socket.AF_UNIX) as b:
                a.bind(str(first))
                a.listen()
                # A stale pathname must not qualify.
                with socket.socket(socket.AF_UNIX) as stale:
                    stale.bind(str(second))
                child, read = spawn()
                try:
                    assert not select.select([read], [], [], 0.25)[0]
                    second.unlink()
                    b.bind(str(second))
                    b.listen()
                    # Neither listener has accepted a connection yet.
                    wait_bytes(read, b'\n')
                    for listener in (a, b):
                        listener.settimeout(2)
                        conn, _ = listener.accept()
                        with conn:
                            conn.settimeout(2)
                            assert conn.recv(1) == b'', 'readiness sent a protocol request'
                finally:
                    stop(child, read)

            # Unselected providers do not create expectations.
            (manifests / 'first').unlink()
            (manifests / 'second').unlink()
            child, read = spawn()
            try:
                wait_bytes(read, b'\n')
            finally:
                stop(child, read)

            (manifests / 'missing').write_text(str(root / 'missing.sock') + '\n')
            child, read = spawn()
            try:
                assert select.select([read], [], [], 18)[0], 'startup wait was unbounded'
                assert os.read(read, 100) == b'', 'readiness reported a missing listener'
                assert child.wait(timeout=2) != 0
                assert b'startup deadline (missing)' in child.stderr.read()
            finally:
                stop(child, read)
            (manifests / 'missing').unlink()

            (manifests / 'unsafe').symlink_to(first)
            child, read = spawn()
            try:
                wait_bytes(read, b'')
                assert child.wait(timeout=5) != 0
                assert b'manifest unsafe' in child.stderr.read()
            finally:
                stop(child, read)
        finally:
            bus.terminate()
            bus.communicate(timeout=5)


if __name__ == '__main__':
    main(sys.argv[1])
