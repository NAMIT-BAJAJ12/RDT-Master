#ifndef RECEIVER_H
#define RECEIVER_H

#include "config.h"

unsigned long long get_seqno(const void*);
const unsigned char *get_data(const void*);
void send_ack(unsigned long long);
void rdt_recv(const unsigned char *pkt, size_t len);
void notify_app();
size_t app_recv(unsigned char *buf, size_t len);

#endif
