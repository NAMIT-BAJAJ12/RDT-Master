#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <assert.h>
#include "receiver.h"
#include "config.h"

/*
 * Receiver implementation notes:
 * - Maintain a dynamic list of out-of-order segments: each segment has a starting
 *   seqno and a buffer with payload bytes.
 * - expected_seq is the next byte we are waiting for (i.e., the cumulative ack).
 * - When a packet arrives:
 *     - If we already have a segment starting at that seq, ignore (duplicate).
 *     - Otherwise insert into the segment list.
 *     - Attempt to repeatedly consume any segment whose seq == expected_seq;
 *       each consumed segment's data is appended to the delivery buffer.
 *     - If we appended any bytes to delivery buffer, call notify_app().
 *     - Send a cumulative ack equal to expected_seq after processing.
 *
 * - app_recv: copy up to len bytes from delivery buffer into application buffer,
 *   remove copied bytes from the delivery buffer, and return number copied.
 */

struct segment {
    unsigned long long seq; /* starting byte seqno */
    size_t len;             /* payload length */
    unsigned char *data;    /* payload bytes */
};

static struct segment *segments = NULL;
static size_t seg_count = 0;
static size_t seg_capacity = 0;

/* delivery buffer: contiguous bytes ready for app consumption */
static unsigned char *deliver_buf = NULL;
static size_t deliver_len = 0;
static size_t deliver_capacity = 0;

/* expected_seq is the next byte we expect (and the ack number to send) */
static unsigned long long expected_seq = 0;

static void push_segment(unsigned long long seq, const unsigned char *data, size_t len)
{
    /* ignore zero-length */
    if (len == 0) return;

    /* check if duplicate exact-seq already present */
    for (size_t i = 0; i < seg_count; i++) {
        if (segments[i].seq == seq) {
            return; /* duplicate segment; ignore */
        }
    }

    if (seg_count + 1 > seg_capacity) {
        size_t newcap = seg_capacity ? seg_capacity * 2 : 8;
        segments = realloc(segments, sizeof(*segments) * newcap);
        assert(segments);
        seg_capacity = newcap;
    }
    segments[seg_count].seq = seq;
    segments[seg_count].len = len;
    segments[seg_count].data = malloc(len);
    assert(segments[seg_count].data);
    memcpy(segments[seg_count].data, data, len);
    seg_count++;
}

static int consume_available_segments()
{
    int progressed = 0;
    /* Look for segment starting at expected_seq; if found, append to deliver_buf */
    int found;
    do {
        found = 0;
        size_t found_index = 0;
        for (size_t i = 0; i < seg_count; i++) {
            if (segments[i].seq == expected_seq) {
                found = 1;
                found_index = i;
                break;
            }
        }
        if (found) {
            /* append */
            size_t addlen = segments[found_index].len;
            if (deliver_len + addlen > deliver_capacity) {
                size_t newcap = deliver_capacity ? deliver_capacity * 2 : 1024;
                while (deliver_len + addlen > newcap) newcap *= 2;
                deliver_buf = realloc(deliver_buf, newcap);
                assert(deliver_buf);
                deliver_capacity = newcap;
            }
            memcpy(deliver_buf + deliver_len, segments[found_index].data, addlen);
            deliver_len += addlen;
            expected_seq += addlen;

            /* free and remove segment */
            free(segments[found_index].data);
            /* compact array */
            for (size_t k = found_index + 1; k < seg_count; k++) {
                segments[k - 1] = segments[k];
            }
            seg_count--;
            progressed = 1;
        }
    } while (found);
    return progressed;
}

void rdt_recv(const unsigned char *pkt, size_t len)
{
    assert(len > PACKET_HEADER_LEN);
    unsigned long long seqno = get_seqno(pkt);
    const unsigned char *data = get_data(pkt);
    size_t data_len = len - PACKET_HEADER_LEN;

    /* If the packet starts at or after expected_seq + some huge amount, accept it.
       We simply store it for later assembly. If duplicate seq exists, ignore. */
    push_segment(seqno, data, data_len);

    /* Try to consume as many contiguous segments as possible starting from expected_seq */
    int advanced = consume_available_segments();

    /* If we advanced, notify application that data is available */
    if (advanced) {
        notify_app();
    }

    /* Always send cumulative ack for expected_seq */
    send_ack(expected_seq);
}

size_t app_recv(unsigned char *buf, size_t len)
{
    if (deliver_len == 0) return 0;

    size_t copy = (len < deliver_len) ? len : deliver_len;
    memcpy(buf, deliver_buf, copy);

    /* remove copied bytes from deliver_buf */
    if (copy < deliver_len) {
        memmove(deliver_buf, deliver_buf + copy, deliver_len - copy);
    }
    deliver_len -= copy;

    /* Optionally shrink buffer - but not required */
    return copy;
}
