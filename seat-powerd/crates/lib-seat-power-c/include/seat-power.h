/* SPDX-License-Identifier: GPL-3.0-only */
#ifndef SEAT_POWER_H
#define SEAT_POWER_H
#include <stddef.h>
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif
/* Process-affine, synchronous, NOT thread-safe. Serialize calls on the owning
 * event-loop thread; never use/free an inherited client after fork (exec/_exit).
 * No worker thread/executor.
 * All calls return 0 on success, -1 on error unless documented otherwise.
 * Error strings belong to the client until its next call; never free them.
 * Returned inhibitor FDs belong to caller: close final duplicate to release.
 * Authority/environment remain owned by the trusted parent service. */
typedef struct seat_power_client seat_power_client;
enum seat_power_mode { SEAT_POWER_NORMAL=0, SEAT_POWER_ROOT=1, SEAT_POWER_OBSERVER=2 };
enum seat_power_operation { SEAT_POWER_SUSPEND=0, SEAT_POWER_POWEROFF=1, SEAT_POWER_REBOOT=2 };
enum seat_power_capability { SEAT_POWER_NA=0, SEAT_POWER_NO=1, SEAT_POWER_YES=2 };
enum seat_power_event { SEAT_POWER_ACTION_STARTING=1, SEAT_POWER_ACTION_STOPPED=2, SEAT_POWER_CHANGED=3, SEAT_POWER_BACKLIGHTS=4, SEAT_POWER_BUTTON_PRESSED=5 };
enum seat_power_button { SEAT_POWER_BUTTON_POWER=1, SEAT_POWER_BUTTON_SLEEP=2 };
#define SEAT_POWER_SKIP_INHIBITORS UINT64_C(16)
typedef struct seat_power_snapshot {
    int preparing_for_sleep;
    int preparing_for_shutdown;
    uint64_t inhibit_delay_max_usec;
    /* bit 0 sleep, bit 1 shutdown */
    uint32_t block_inhibited;
    uint32_t delay_inhibited;
    /* -1 unknown, 0 open, 1 closed */
    int lid_closed;
} seat_power_snapshot;
typedef struct seat_power_backlight {
    char *id;
    char *name;
    char *syspath;
    char *connector;
    uint32_t current;
    uint32_t maximum;
} seat_power_backlight;
/* value is a seat_power_operation, seat_power_button, or 0 for invalidations. */
typedef void (*seat_power_event_callback)(void *userdata, int event, int value);
/* On construction failure *out is NULL, and optional *error is malloc-owned;
 * release it with seat_power_string_free. address NULL selects system bus.
 * timeout_ms must be in 1..300000. Normal mode acquires its OWN process access. */
int seat_power_client_new(int mode, const char *address, uint32_t timeout_ms,
                          seat_power_client **out, char **error);
/* After a failed new/reconnect, on the SAME caller thread, 1 means no normal
 * access could have been created (or the mode creates none). Otherwise 0:
 * never automatically retry ambiguous creation/lost replies. Not effect retry
 * permission, not a prediction of success; other calls leave this TLS hint alone. */
int seat_power_last_connect_retryable(void);
void seat_power_client_free(seat_power_client *client);
void seat_power_string_free(char *string);
const char *seat_power_last_error(const seat_power_client *client);
/* Reconnect/reacquire explicitly; never blindly retry an effect or access open. */
int seat_power_reconnect(seat_power_client *client);
int seat_power_capability_get(seat_power_client *client, int operation, int *capability);
/* Success means admitted, not sleep/poweroff completion. */
int seat_power_request(seat_power_client *client, int operation);
/* ROOT ONLY: flags is 0 or SEAT_POWER_SKIP_INHIBITORS (blocks, not delays). */
int seat_power_power_off_with_flags(seat_power_client *client, uint64_t flags);
int seat_power_inhibit(seat_power_client *client, const char *what, const char *who,
                       const char *why, const char *mode, int *fd);
int seat_power_snapshot_get(seat_power_client *client, seat_power_snapshot *snapshot);
/* Caller integrates descriptor/events with poll/Qt QSocketNotifier/etc. dispatch
 * drains at most 128 messages and invokes callbacks synchronously. Also dispatch
 * after synchronous calls and regularly while idle: messages buffered by libdbus
 * need no new kernel readability edge, and one batch may leave more buffered.
 * No callbacks from other methods. Callbacks may call other client methods (e.g.
 * rearm an inhibitor), but must not destroy the client or recursively dispatch. */
int seat_power_poll_fd(seat_power_client *client);
int seat_power_poll_events(seat_power_client *client);
int seat_power_dispatch(seat_power_client *client, seat_power_event_callback callback, void *userdata);
int seat_power_backlights_list(seat_power_client *client, seat_power_backlight **items, size_t *count);
void seat_power_backlights_free(seat_power_backlight *items, size_t count);
int seat_power_brightness_get(seat_power_client *client, const char *id, uint32_t *current, uint32_t *maximum);
int seat_power_brightness_set(seat_power_client *client, const char *id, uint32_t value, uint32_t *actual);
#ifdef __cplusplus
}
#endif
#endif
