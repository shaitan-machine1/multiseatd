#!/usr/bin/env python3
"""Run with namespace root and a disposable /run."""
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
        (manifests / 'missing').write_text(str(root / 'missing.sock') + '\n')
        (manifests / 'unsafe').symlink_to(root / 'missing.sock')
        bus = subprocess.Popen(
            ['dbus-daemon', '--session', '--nofork', '--print-address=1',
             '--address=unix:path=' + str(root / 'bus')],
            stdout=subprocess.PIPE, text=True,
        )
        try:
            address = bus.stdout.readline().strip()
            assert address.startswith('unix:path=' + str(root))
            with socket.socket(socket.AF_UNIX) as listener:
                path = root / 'listening.sock'
                listener.bind(str(path))
                listener.listen()
                (manifests / 'listening').write_text(str(path) + '\n')
                read, write = os.pipe()
                child = subprocess.Popen(
                    [binary, '--bus-address', address, '--manifest-directory',
                     str(manifests), '--ready-fd', str(write)], pass_fds=(write,),
                )
                os.close(write)
                try:
                    assert select.select([read], [], [], 3)[0], 'readiness waited for providers'
                    assert os.read(read, 100) == b'\n'
                    assert os.read(read, 100) == b''
                    assert not select.select([listener], [], [], 0.1)[0], 'startup probed a socket'
                finally:
                    os.close(read)
                    child.terminate()
                    if child.poll() is None:
                        try:
                            child.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            child.kill()
                            child.wait()
                            raise
                    assert child.returncode == 0
                    assert not Path('/run/seat-contextd.lock').exists()
        finally:
            bus.terminate()
            bus.communicate(timeout=5)


if __name__ == '__main__':
    main(sys.argv[1])
