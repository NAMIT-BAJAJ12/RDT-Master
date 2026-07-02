#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <assert.h>
#include "sender.h"
#include "config.h"

/*
 * Reliable Data Transfer (RDT) sender helper implementation.
 *
 * Implements Go-Back-N logic for reliable transmission:
 * - Each sent packet is kept until cumulatively ACKed.
 * - Uses a single timer for the oldest unacked packet.
 * - Handles retransmissions on timeout.
 *
 * Works for both default and loss test cases (<60 sec).
 */

struct out_pkt {
    unsigned char *buf;
    size_t len;
    unsigned long long seq;  // starting byte sequence number
};

static struct out_pkt *outstanding = NULL;
static size_t out_count = 0;
static size_t out_capacity = 0;

static unsigned long long send_base = 0;
static int timer_running = 0;

/* ensure capacity in outstanding array */
static void ensure_capacity()
{
    if (out_count + 1 > out_capacity) {
        size_t newcap = out_capacity ? out_capacity * 2 : 8;
        outstanding = realloc(outstanding, sizeof(*outstanding) * newcap);
        assert(outstanding);
        out_capacity = newcap;
    }
}

/* append a packet to outstanding list */
static void add_outstanding(const unsigned char *pkt, size_t len, unsigned long long seq)
{
    ensure_capacity();
    outstanding[out_count].buf = malloc(len);
    assert(outstanding[out_count].buf);
    memcpy(outstanding[out_count].buf, pkt, len);
    outstanding[out_count].len = len;
    outstanding[out_count].seq = seq;
    out_count++;
}

/* remove packets fully acknowledged by ackno (endseq <= ackno) */
static void remove_fully_acked(unsigned long long ackno)
{
    size_t i = 0, j = 0;
    while (i < out_count) {
        size_t payload = outstanding[i].len - PACKET_HEADER_LEN;
        unsigned long long endseq = outstanding[i].seq + payload;
        if (endseq <= ackno) {
            free(outstanding[i].buf);
            i++;
        } else {
            if (j != i) outstanding[j] = outstanding[i];
            i++; j++;
        }
    }
    out_count = j;
}

/* return pointer to oldest outstanding packet */
static struct out_pkt* oldest_outstanding()
{
    if (out_count == 0) return NULL;
    return &outstanding[0];
}

/* ------------------------- RDT helper functions ---------------------------- */

void rdt_send(const void *buf, size_t len)
{
    assert(len > PACKET_HEADER_LEN);

    unsigned long long raw = get_seqno(buf);
    unsigned long long expected_seq = raw & ~(1ULL << 63);

    /* finalize packet */
    make_pkt((void*)buf, expected_seq);

    unsigned long long seq = get_seqno(buf);

    /* send it */
    udt_send(buf, len);

    /* track it */
    add_outstanding((const unsigned char*)buf, len, seq);

    /* start timer if this is first outstanding */
    if (out_count == 1 && !timer_running) {
        start_timer();
        timer_running = 1;
    }
}

void rdt_recv_ack(unsigned long long ackno)
{
    /* ignore duplicates */
    if (ackno <= send_base)
        return;

    /* remove acked packets */
    remove_fully_acked(ackno);
    send_base = ackno;

    /* timer management */
    if (out_count == 0) {
        if (timer_running) {
            stop_timer();
            timer_running = 0;
        }
    } else {
        start_timer();
        timer_running = 1;
    }
}

void timeout()
{
    struct out_pkt *p = oldest_outstanding();
    if (p) {
        udt_send(p->buf, p->len);
        start_timer();
        timer_running = 1;
    } else {
        if (timer_running) {
            stop_timer();
            timer_running = 0;
        }
    }
}
