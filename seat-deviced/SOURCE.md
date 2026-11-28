# Provenance and license

Device broker, Linux ACL rewriting, seatd framing and seat-udev were extracted
from https://github.com/shaitan-machine1/multiseatd at
`11ef8e31d1aacc1c7fa7fa5de7f286cd7a5ddff5` (GPL-3.0-only), preserving substantive
identity, withdrawal, publication, ancillary ownership and ACL compensation tests.
Existing ACL backend notices also identify the earlier aclad extraction.

The server execution adapter replaces Tokio with an explicit server-owned async
executor, a bounded four-worker effect pool and a reserved cleanup worker. No
client library starts an executor. New all-seat coordination, inventory and
control integration code is GPL-3.0-only, with no compatibility alias for the
former per-seat daemon or VT-switch forwarding.
