/* SPDX-License-Identifier: GPL-3.0-only */
#include <seat-power.h>
#include <assert.h>
#include <stddef.h>

/* Invalid mode is rejected before any bus connection, access or effect. */
int main(void) {
    seat_power_client *client = NULL;
    char *error = NULL;
    assert(seat_power_client_new(99, NULL, 1000, &client, &error) == -1);
    assert(client == NULL && error != NULL);
    assert(seat_power_last_connect_retryable() == 0);
    seat_power_string_free(error);
    seat_power_client_free(NULL);
    return 0;
}
