/* SPDX-License-Identifier: MIT */
#include <assert.h>
#include <errno.h>
#include <libseat.h>
#include <stdio.h>
#include <string.h>

static void enable(struct libseat *seat, void *data) {
    (void)seat;
    ++*(int *)data;
}

static void disable(struct libseat *seat, void *data) {
    (void)data;
    assert(libseat_disable_seat(seat) == 0);
}

static void signal_parent(char marker) {
    assert(putchar(marker) == marker);
    assert(fflush(stdout) == 0);
}

int main(int argc, char **argv) {
    assert(argc == 2);
    int inactive = strcmp(argv[1], "inactive") == 0;
    int enabled = 0;
    const struct libseat_seat_listener listener = {enable, disable};
    struct libseat *seat = libseat_open_seat(&listener, &enabled);
    assert(seat != NULL);
    assert(libseat_dispatch(seat, 0) >= 0);
    assert(enabled == !inactive);

    if (inactive) {
        int fd = -1;
        assert(libseat_open_device(seat, "/dev/null", &fd) == -1);
        assert(errno == EACCES && fd == -1 && enabled == 0);
        signal_parent('I'); /* Ask the fixture to grant access now. */
        while (!enabled)
            assert(libseat_dispatch(seat, 2000) > 0);
        assert(enabled == 1);
    }
    assert(libseat_close_seat(seat) == 0);
    signal_parent('D');
    return 0;
}
