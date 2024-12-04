// SPDX-License-Identifier: BSD-3-Clause

#include <pthread.h>
#include <fcntl.h>
#include <unistd.h>

#include "consumer.h"
#include "ring_buffer.h"
#include "packet.h"
#include "utils.h"
#include "log/log.h"

static pthread_mutex_t MUTEX_LOG = PTHREAD_MUTEX_INITIALIZER;

void consumer_thread(so_consumer_ctx_t *ctx)
{
	so_ring_buffer_t *rb = ctx->producer_rb;
	struct so_packet_t pkt;

	while (rb->len > 0 || !rb->stop) {
		ssize_t result = ring_buffer_dequeue(rb, &pkt, PKT_SZ);

		if (result == -1)
			break;

		int action = process_packet(&pkt);
		unsigned long hash = packet_hash(&pkt);
		unsigned long timestamp = pkt.hdr.timestamp;
		char *res = RES_TO_STR(action);

		pthread_mutex_lock(ctx->file_mutex);
		dprintf(ctx->out_fd, "%s %016lx %lu\n", res, hash, timestamp);
		pthread_mutex_unlock(ctx->file_mutex);
	}
}

int create_consumers(pthread_t *tids,
					 int num_consumers,
					 struct so_ring_buffer_t *rb,
					 const char *out_filename)
{
	so_consumer_ctx_t *contexts = malloc(num_consumers * sizeof(so_consumer_ctx_t));

	int out_fd = open(out_filename, O_RDWR | O_CREAT | O_TRUNC, 0644);

	if (out_fd < 0 || pthread_mutex_init(&MUTEX_LOG, NULL) != 0 || !contexts) {
		free(contexts);
		return -1;
	}

	int ok = 1;

	for (int i = 0; i < num_consumers; i++) {
		contexts[i].producer_rb = rb;
		contexts[i].out_fd = out_fd;
		contexts[i].file_mutex = &MUTEX_LOG;

		if (pthread_create(&tids[i], NULL, (void *)consumer_thread, &contexts[i]) != 0) {
			ok = 0;
			break;
		}
	}
	if (!ok)
		return -1;
	return num_consumers;
}
