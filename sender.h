#ifndef SENDER_H
#define SENDER_H

#include "config.h"

void udt_send(const void *pkt, size_t len);
void rdt_send(const void *msg, size_t len);
void make_pkt(const void *msg, unsigned long long seqno);
unsigned long long get_seqno(const void *pkt);
void rdt_recv_ack(unsigned long long);
void start_timer();
void timeout();
void stop_timer();

#endif
