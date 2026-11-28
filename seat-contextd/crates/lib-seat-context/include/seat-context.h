/* SPDX-License-Identifier: GPL-3.0-only */
#ifndef SGLOGIN_SEAT_CONTEXT_H
#define SGLOGIN_SEAT_CONTEXT_H
#ifdef __cplusplus
extern "C" {
#endif
/* New independent seatd connection for this process and its retained context.
 * Returns an owned CLOEXEC FD or -1 with errno. Does not consume/unset
 * SEAT_CONTEXTD_AUTHORITY_FD. No implicit fallback or creation retry. */
int seat_context_open_seatd(void);
/* Borrowed thread-local error, valid until the next failed call on this thread. */
const char *seat_context_last_error(void);
#ifdef __cplusplus
}
#endif
#endif
