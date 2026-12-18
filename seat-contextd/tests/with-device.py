#!/usr/bin/env python3
"""Exercise the real exec wrapper against a private D-Bus OpenService stand-in."""
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time

from gi.repository import Gio, GLib


BUS_NAME = 'org.SGLogin.SeatContextd'
OBJECT_PATH = '/org/SGLogin/SeatContextd'
AUTHORITY = 'SEAT_CONTEXTD_AUTHORITY_FD'
API = Gio.DBusNodeInfo.new_for_xml(f'''
<node><interface name="{BUS_NAME}.Manager"><method name="OpenService">
  <arg type="s" direction="in"/><arg type="ay" direction="in"/>
  <arg type="h" direction="in"/><arg type="h" direction="out"/>
</method></interface></node>''')

CHILD = '''
import os, socket, sys
assert 'SEAT_CONTEXTD_AUTHORITY_FD' not in os.environ
assert os.environ['LIBSEAT_BACKEND'] == 'seatd'
assert os.environ['SEATD_SOCK'] == 'untouched'
assert os.environ['NOTIFY_FD'] == sys.argv[1]
with os.scandir('/proc/self/fd') as entries:
    assert all(os.readlink(entry.path) != f'socket:[{sys.argv[3]}]' for entry in entries)
with socket.socket(fileno=int(os.environ['SEATD_FD'])) as peer:
    assert peer.recv(1) == b'B'
    peer.sendall(b'S')
os.write(int(sys.argv[2]), b'U')
os.write(int(sys.argv[1]), b'READY=1\\n')
'''


def check(wrapper, address):
    connection = Gio.DBusConnection.new_for_address_sync(
        address, Gio.DBusConnectionFlags.AUTHENTICATION_CLIENT |
        Gio.DBusConnectionFlags.MESSAGE_BUS_CONNECTION, None, None)
    reply = connection.call_sync('org.freedesktop.DBus', '/org/freedesktop/DBus',
                                 'org.freedesktop.DBus', 'RequestName',
                                 GLib.Variant('(su)', (BUS_NAME, 4)),
                                 GLib.VariantType.new('(u)'), Gio.DBusCallFlags.NONE, 3000, None)
    assert reply.unpack() == (1,)
    authority, authority_peer = socket.socketpair()
    with tempfile.TemporaryFile() as unrelated, authority, authority_peer:
        # Retain the peer for this synthetic authority until the child exits.
        # The stand-in validates the endpoint's identity, not just the FD number.
        inode = os.fstat(authority.fileno()).st_ino
        peers = []

        def open_service(_conn, _sender, _path, _iface, _method, parameters, invocation):
            service, payload, handle = parameters.unpack()
            received = invocation.get_message().get_unix_fd_list().get(handle)
            with os.fdopen(received, 'rb') as fd:
                if service != 'seat-deviced' or payload or os.fstat(fd.fileno()).st_ino != inode:
                    invocation.return_dbus_error(BUS_NAME + '.Error.NotAuthorized', 'unexpected request')
                    return
            parent, child = socket.socketpair()
            with child:
                outgoing = Gio.UnixFDList.new()
                handle = outgoing.append(child.fileno())
            parent.settimeout(3)
            parent.sendall(b'B')
            peers.append(parent)
            invocation.return_value_with_unix_fd_list(GLib.Variant('(h)', (handle,)), outgoing)

        registration = connection.register_object(OBJECT_PATH, API.interfaces[0], open_service, None, None)
        ready_read, ready_write = os.pipe()
        env = dict(os.environ, DBUS_SYSTEM_BUS_ADDRESS=address, NOTIFY_FD=str(ready_write),
                   LIBSEAT_BACKEND='seat-contextd', SEATD_FD='999', SEATD_SOCK='untouched')
        env[AUTHORITY] = str(authority.fileno())
        try:
            with subprocess.Popen([wrapper, '--', sys.executable, '-c', CHILD,
                                   str(ready_write), str(unrelated.fileno()), str(inode)],
                                  env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                  stderr=subprocess.STDOUT,
                                  pass_fds=(authority.fileno(), ready_write, unrelated.fileno())) as run:
                try:
                    end = time.monotonic() + 8
                    context = GLib.MainContext.default()
                    while run.poll() is None and time.monotonic() < end:
                        context.iteration(False)
                        time.sleep(.01)
                    assert run.poll() is not None, 'wrapper child timed out'
                    assert run.returncode == 0, run.stdout.read().decode(errors='replace')
                finally:
                    if run.poll() is None:
                        run.kill()
            os.close(ready_write)
            ready_write = None
            assert os.read(ready_read, 64) == b'READY=1\n'
            assert len(peers) == 1 and peers[0].recv(1) == b'S'
            unrelated.seek(0)
            assert unrelated.read() == b'U'
        finally:
            connection.unregister_object(registration)
            for peer in peers:
                peer.close()
            if ready_write is not None:
                os.close(ready_write)
            os.close(ready_read)


def main():
    if os.geteuid() != 0 or Path('/proc/self/uid_map').read_text().split()[:2] == ['0', '0']:
        print('SKIP: run in a disposable mapped-root namespace (see README)', file=sys.stderr)
        sys.exit(77)
    wrapper = Path(sys.argv[1]).resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix='seat-wrapper-') as tmp:
        bus = f'unix:path={tmp}/bus'
        config = Path(tmp) / 'bus.conf'
        config.write_text(f'''<busconfig><type>system</type><listen>{bus}</listen>
<auth>EXTERNAL</auth><policy context="default"><allow own="*"/>
<allow send_destination="*"/><allow receive_sender="*"/></policy></busconfig>''')
        with subprocess.Popen(['dbus-daemon', '--nofork', f'--config-file={config}', '--print-address=1'],
                              stdout=subprocess.PIPE, text=True) as daemon:
            try:
                assert daemon.stdout.readline().strip().split(',', 1)[0] == bus
                check(wrapper, bus)
            finally:
                daemon.terminate()
    print('PASS: with-device passed the fresh seatd stream, preserved readiness and an unrelated FD, and dropped marked authority')


if __name__ == '__main__':
    main()
