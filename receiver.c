#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdbool.h>
#include <assert.h>
#include "config.h"
#include "receiver.h"

enum {
	NO_EXIT,
	CAN_EXIT,
	CAN_RETURN,
};

static unsigned char *file = NULL;
static size_t num_bytes_received = 0;
static size_t file_size = 0;
bool connection_established = false;
int can_exit = NO_EXIT;

struct server_data {
	unsigned long long checksum;
	size_t total_bytes;
};

static unsigned long long compute_checksum(size_t len)
{
	unsigned long long checksum = 0;
	size_t i;
	
	for (i = 0; i < len; i++) {
		checksum += (file[i] * (i+1)) % 512;
	}
	return checksum;
}

void* thread_fn(void *arg) {
  struct hostent *hp;
  struct sockaddr_in sin;
	struct server_data d;
  int s;

  hp = gethostbyname(SERVER_IP);
  if (!hp) {
    fprintf(stderr, "unknown host: %s\n", SERVER_IP);
    exit(1);
  }

  /* build address data structure */
  bzero((char *)&sin, sizeof(sin));
  sin.sin_family = AF_INET;
  bcopy(hp->h_addr, (char *)&sin.sin_addr, hp->h_length);
  sin.sin_port = htons(TCP_PORT);

  /* active open */
  if ((s = socket(PF_INET, SOCK_STREAM, 0)) < 0) {
    perror("socket");
    exit(1);
  }

  if (connect(s, (struct sockaddr *)&sin, sizeof(sin)) < 0)
  {
    perror("connect");
    close(s);
    exit(1);
  }
	connection_established = true;

	while (1) {
		if (recv(s, &d, sizeof(d), 0) < 0) {
			perror("error recv\n");
			break;
		}
		if (d.total_bytes == 0) {
			break;
		}

		int iter = 0;
		while (num_bytes_received != d.total_bytes) {
			iter++;
			usleep(100000);
			if (iter == 50) {
				printf("waiting for %zd bytes\n", d.total_bytes - num_bytes_received);
				iter = 0;
			}
		}

		unsigned long long check = compute_checksum(d.total_bytes);
		int success = 1;

		if (check != d.checksum) {
			success = 0;
		}

		if (send(s, &success, sizeof(success), 0) != sizeof(success)) {
			perror("error send\n");
			break;
		}
		if (success == 0) {
			perror("checksum didn't match test failed\n");
			break;
		}
	}
	can_exit = CAN_EXIT;
	close(s);
	while (can_exit != CAN_RETURN) {
		usleep(10000);
	}
	return NULL;
}

void alternet_channel(pthread_t *t) {
	pthread_create(t, NULL, thread_fn, NULL);
	while (!connection_established) {
		usleep(1000);
	}
}

static int sock = -1;
static struct sockaddr_in servaddr;
static int can_receive = 0;

void notify_app() {
	can_receive = 1;
}

unsigned long long get_seqno(const void *pkt)
{
	return *(unsigned long long*)pkt;
}

const unsigned char* get_data(const void *pkt)
{
	return (void*)pkt + PACKET_HEADER_LEN;
}

static void check_valid_pkt(unsigned char *pkt, int len) {
	assert(len > 8);
	if (pkt[0] != pkt[8] || (pkt[7] & 0x80)) {
		printf("illegal seqno\n");
		assert(0);
	}
}

void send_ack(unsigned long long seqno)
{
	size_t n = sendto(sock, &seqno, sizeof(seqno), 0, 
		(struct sockaddr*)&servaddr, sizeof(servaddr));
	if (n != sizeof(seqno)) {
		perror("send error");
	}
}

static ssize_t recv_packet(void *buf, int len) {
	size_t n;
	struct sockaddr saddr;
	socklen_t slen = sizeof(saddr);

	assert(sock != -1);
	assert(len <= MAX_PACKET_SIZE);
	n = recvfrom(sock, buf, len, 0, &saddr, &slen);
	if (n <= 0) {
		perror("recv error");
	}
	else {
		check_valid_pkt(buf, len);
	}
	return n;
}

static void write_to_file(const void *data, size_t size)
{
	assert(file_size >= num_bytes_received);
	if (file_size < num_bytes_received + size) {
		file_size += (1000 * MAX_PACKET_SIZE) + size;
		unsigned char *newfile = malloc(file_size);
		assert(newfile);
		memcpy(newfile, file, num_bytes_received);
		free(file);
		file = newfile;
	}
	memcpy(&file[num_bytes_received], data, size);
	num_bytes_received += size;
}

static void must_recv()
{
	unsigned char buf[143];
	int r = app_recv(buf, sizeof(buf));
	assert(r > 0 && r <= sizeof(buf));
	write_to_file(buf, r);
	do {
		r = app_recv(buf, sizeof(buf));
		if (r > 0) {
			assert(r <= sizeof(buf));
			write_to_file(buf, r);
		}
	} while (r > 0);
}

static int open_udp_sock()
{
	struct sockaddr_in cliaddr;

	int s = socket(AF_INET, SOCK_DGRAM, 0);
	if (s < 0) {
		perror("socket creation failed");
		exit(0);
	}

	memset(&servaddr, 0, sizeof(servaddr));
	servaddr.sin_family = AF_INET;
	servaddr.sin_port = htons(S_PORT);
	servaddr.sin_addr.s_addr = INADDR_ANY;


	memset(&cliaddr, 0, sizeof(servaddr));
	cliaddr.sin_family = AF_INET;
	// binds the socket to all available interfaces
	cliaddr.sin_addr.s_addr = INADDR_ANY;
	cliaddr.sin_port = htons(C_PORT);

	if (bind(s, (const struct sockaddr *)&cliaddr, sizeof(cliaddr)) < 0) {
		perror("bind failed");
		close(s);
		exit(0);
	}
	return s;
}

int main() {
	pthread_t t;
	alternet_channel(&t);
	fd_set readfds;
	ssize_t n;
	struct timeval tv;
	int activity;
	int s = open_udp_sock();
	close(s);
	sock = open_udp_sock();

	while (can_exit == NO_EXIT) {
		FD_ZERO(&readfds);
		FD_SET(sock, &readfds);
		tv.tv_sec = 1;
		tv.tv_usec = 0;

		activity = select(sock + 1, &readfds, NULL, NULL, &tv);

		if (activity < 0) {
			perror("select");
			break;
		} else if (activity == 0) {
			continue;
		}

		if (FD_ISSET(sock, &readfds)) {
			unsigned char buf[MAX_PACKET_SIZE];
			n = recv_packet(buf, MAX_PACKET_SIZE);
			if (n <= 0) {
    		perror("recv packet");
			}
			if (n > 0) {
				assert(n < MAX_PACKET_SIZE);
				rdt_recv(buf, n);
			}

			if (can_receive) {
				must_recv();
				can_receive = 0;
			}
		}
	}

	close(sock);
	can_exit = CAN_RETURN;
	pthread_join(t, NULL);

	return 0;
}
