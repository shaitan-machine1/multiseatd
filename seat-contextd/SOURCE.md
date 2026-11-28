# Extraction provenance

The Linux VT owner, context authority registry, authenticated master tracking,
UUID parsing, launch sanitation and without-seat worker were extracted and adapted
from https://github.com/shaitan-machine1/multiseatd at
`11ef8e31d1aacc1c7fa7fa5de7f286cd7a5ddff5`.

The installed-FD ancillary ownership algorithm was extracted from that source's
`crates/dev-broker/src/seatd/transport.rs`. In particular, MSG_CTRUNC rejection
must close descriptors that did fit, not only rely on the kernel closing excess
SCM_RIGHTS descriptors.

The original project is GPL-3.0-only. This extraction preserves that license and
substantive tests. New protocol and all-seat SDK/controller code is GPL-3.0-only.
The extraction is intentionally incompatible with the former per-seat D-Bus API;
there is no automatic old resource reconstruction or compatibility alias.
