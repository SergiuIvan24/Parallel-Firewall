// SPDX-License-Identifier: BSD-3-Clause
#include <stdlib.h>
#include <pthread.h>
#include "ring_buffer.h"

int ring_buffer_init(so_ring_buffer_t *ring, size_t cap)
{
	ring->stop = false;
	ring->data = (char *)malloc(cap * sizeof(char));
	ring->cap = cap;
	ring->read_pos = 0;
	ring->len = 0;
	ring->write_pos = 0;

	pthread_mutex_init(&ring->mutex, NULL);
	pthread_cond_init(&ring->not_empty, NULL);
	pthread_cond_init(&ring->not_full, NULL);
	pthread_mutex_init(&ring->file_mutex, NULL);

	return 1;
}

ssize_t ring_buffer_enqueue(so_ring_buffer_t *ring, void *data, size_t size)
{
	pthread_mutex_lock(&ring->mutex);
	while (ring->len + size > ring->cap && !ring->stop)
		pthread_cond_wait(&ring->not_full, &ring->mutex);

	if (ring->stop) {
		pthread_mutex_unlock(&ring->mutex);
		return -1;
	}

	size_t pos = ring->write_pos;

	for (size_t i = 0; i < size; i++) {
		ring->data[pos] = ((char *)data)[i];
		pos++;
		if (pos == ring->cap)
			pos = 0;
	}

	ring->write_pos += size;
	if (ring->write_pos >= ring->cap)
		ring->write_pos -= ring->cap;
	ring->len += size;

	pthread_cond_signal(&ring->not_empty);
	pthread_mutex_unlock(&ring->mutex);
	return size;
}


ssize_t ring_buffer_dequeue(so_ring_buffer_t *ring, void *data, size_t size)
{
	pthread_mutex_lock(&ring->mutex);
	while (ring->len < size && !ring->stop)
		pthread_cond_wait(&ring->not_empty, &ring->mutex);

	if (ring->stop && ring->len < size) {
		pthread_mutex_unlock(&ring->mutex);
		return -1;
	}

	size_t pos = ring->read_pos;

	for (size_t i = 0; i < size; i++) {
		((char *)data)[i] = ring->data[pos];

		pos++;
		if (pos == ring->cap)
			pos = 0;
	}

	ring->read_pos += size;
	if (ring->read_pos >= ring->cap)
		ring->read_pos -= ring->cap;
	ring->len -= size;

	pthread_cond_signal(&ring->not_full);
	pthread_mutex_unlock(&ring->mutex);
	return size;
}


void ring_buffer_destroy(so_ring_buffer_t *ring)
{
	free(ring->data);
	pthread_mutex_destroy(&ring->mutex);
	pthread_mutex_destroy(&ring->file_mutex);
	pthread_cond_destroy(&ring->not_empty);
	pthread_cond_destroy(&ring->not_full);
}

void ring_buffer_stop(so_ring_buffer_t *ring)
{
	pthread_mutex_lock(&ring->mutex);
	ring->stop = true;
	pthread_mutex_unlock(&ring->mutex);
}

