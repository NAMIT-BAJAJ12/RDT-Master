#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <arpa/inet.h>
#include <pthread.h>
#include <stdbool.h>
#include <assert.h>
#include <poll.h>
#include "config.h"
#include "sender.h"

enum {
	NONE,
	TEST_PASSED,
	TEST_FAILED
};

// THREAD DATA
enum {
	CHECKPOINT_NONE,
	CHECKPOINT_IN_PROGRESS,
	CHECKPOINT_DONE,
};

#define INVALID_SEQNO (1ULL << 63)

static pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t cond = PTHREAD_COND_INITIALIZER;
static size_t total_bytes_created = 0;
static unsigned long long __checksum = 0;
static int checkpoint = CHECKPOINT_NONE;
static bool connection_established = false;
static int test_status = NONE;

struct server_data {
	unsigned long long checksum;
	size_t total_bytes;
};

static void wait_for_checkpoint()
{
	if (checkpoint != CHECKPOINT_IN_PROGRESS) {
		pthread_mutex_lock(&mutex);
		while (checkpoint != CHECKPOINT_IN_PROGRESS && test_status == NONE) {
			pthread_cond_wait(&cond, &mutex);
		}
		pthread_mutex_unlock(&mutex);
	}
}

static void enable_checkpoint()
{
	pthread_mutex_lock(&mutex);
	checkpoint = CHECKPOINT_IN_PROGRESS;
	pthread_cond_signal(&cond);
	pthread_mutex_unlock(&mutex);
}

void* thread_fn(void *arg) {
  struct sockaddr_in sin;
	struct server_data d;
	socklen_t addr_len;
  int s, new_s;
	int opt = 1;

  /* build address data structure */
  bzero((char *)&sin, sizeof(sin));
  sin.sin_family = AF_INET;
	sin.sin_addr.s_addr = INADDR_ANY;
  sin.sin_port = htons(TCP_PORT);


	/* setup passive open */
	if ((s = socket(PF_INET, SOCK_STREAM, 0)) < 0) {
		perror("socket failed");
		exit(1);
	}

	setsockopt(s, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

	if ((bind(s, (struct sockaddr *)&sin, sizeof(sin))) < 0) {
		perror("bind failed");
		exit(1);
	}
	if (listen(s, 2) < 0) {
		perror("listen failed");
		exit(1);
	}
	if ((new_s = accept(s, (struct sockaddr *)&sin, &addr_len)) < 0) {
		perror("accept failed");
		exit(1);
	}
	connection_established = true;

	int success;

	while (1) {
		wait_for_checkpoint();
		assert(checkpoint == CHECKPOINT_IN_PROGRESS);
		
		if (test_status == NONE) {
			d.checksum = __checksum;
			d.total_bytes = total_bytes_created;
		}
		else {
			d.checksum = 0;
			d.total_bytes = 0;
		}

		if (send(new_s, &d, sizeof(d), 0) != sizeof(d)) {
			perror("error send\n");
			exit(0);
		}
		if (test_status != NONE) {
			close(new_s);
			close(s);
			return NULL;
		}
		
		if (recv(new_s, &success, sizeof(success), 0) != sizeof(success)) {
			perror("error recv\n");
			exit(0);
		}

		if (success == 0) {
			perror("checksum didn't match test failed\n");
			close(new_s);
			close(s);
			test_status = TEST_FAILED;
			checkpoint = CHECKPOINT_DONE;
			return NULL;
		}
		checkpoint = CHECKPOINT_DONE;
	}
}

void alternet_channel(pthread_t *t) {
	pthread_create(t, NULL, thread_fn, NULL);
	while (!connection_established) {
		usleep(1000);
	}
}

// APP DATA
static size_t total_bytes_sent = 0;
static int sock = -1;
static struct sockaddr_in cliaddr;
static int timer_is_on = 0;
static int drop_rate = 0;
static size_t checkpoint_bytes = 0;
static unsigned long long max_seqno = 1;

#define TIMEOUT 30
#define BATCH_SIZE 20

void start_timer() {
	timer_is_on = 1;
}

void stop_timer() {
	timer_is_on = 0;
}

struct pkt_header {
	unsigned long long seqno;
	unsigned char data[];
};

void make_pkt(const void *pkt, unsigned long long seqno)
{
	unsigned long long old = ((struct pkt_header*)pkt)->seqno;
	assert(old & INVALID_SEQNO);
	unsigned long long expected_seqno = (old & ~INVALID_SEQNO);
	if (expected_seqno != seqno) {
		printf("expecting seqno %lld got %lld\n", expected_seqno, seqno);
		assert(0);
	}
	((struct pkt_header*)pkt)->seqno = seqno;
}

unsigned long long get_seqno(const void *pkt)
{
	return ((struct pkt_header*)pkt)->seqno;
}

static void create_pkt(unsigned char *buf, size_t pkt_sz, unsigned long long seqno)
{
	assert(pkt_sz > PACKET_HEADER_LEN && pkt_sz < MAX_PACKET_SIZE);
	size_t i;
	struct pkt_header *pkt = (struct pkt_header*)buf;
	pkt->seqno = ((seqno - 1) | INVALID_SEQNO);
	max_seqno = seqno;

	for (i = 0; i < pkt_sz - PACKET_HEADER_LEN; i++) {
		unsigned char c = (i == 0) ?  ((pkt->seqno) & 0xFF) :  rand() % 256;
		pkt->data[i] = c;
		__checksum += (c * seqno) % 512;
		seqno++;
	}
	total_bytes_created += pkt_sz - PACKET_HEADER_LEN;
	checkpoint_bytes += pkt_sz - PACKET_HEADER_LEN;
}

void udt_send(const void *pkt, size_t len)
{
	total_bytes_sent += len - PACKET_HEADER_LEN;
	assert(len > PACKET_HEADER_LEN);

	unsigned long long seqno = get_seqno(pkt);
	if (seqno >= max_seqno) {
		printf("illegal seqno must be less than %lld\n", max_seqno);
		assert(0);
	}

	ssize_t n;
	int v = rand() % 100;
	if (v < drop_rate) {
		// drop packet
		return;
	}

	assert(sock != -1);
	assert(len < MAX_PACKET_SIZE);
	n = sendto(sock, pkt, len, 0, 
		(const struct sockaddr *)&cliaddr, sizeof(cliaddr));
	if (n != len)
	{
		perror("send error");
	}
}

static unsigned long long recv_ack()
{
	size_t n;
	struct sockaddr saddr;
	socklen_t slen = sizeof(saddr);
	unsigned long long ack;

	assert(sock != -1);
	n = recvfrom(sock, &ack, sizeof(ack), 0, &saddr, &slen);
	if (n != sizeof(ack))
	{
		perror("recv error1");
	}
	return ack;
}

static void sender_poll(int sock, int timeout_ms)
{
	struct pollfd fds[1];
	int ret;
	static unsigned long long last_ack = 0xFFFFFFFFFFFF;
	int duplicate = 0;
	int timer_was_invoked = 0;

	fds[0].fd = sock;
	fds[0].events = POLLIN;

	do {
		ret = poll(fds, 1, timeout_ms);
		if (ret > 0)
		{
			if ((fds[0].revents & POLLIN))
			{
				unsigned long long ackno = recv_ack();
				duplicate = (last_ack == ackno);
				last_ack = ackno;
				rdt_recv_ack(ackno);
			}
		}
		else if (timeout_ms > 0 && timer_is_on)
		{
			stop_timer();
			timeout();
			timer_was_invoked = 1;
		}
		timeout_ms = 0;
	} while (ret > 0);

	if (duplicate && timer_is_on && !timer_was_invoked) {
		sender_poll(sock, (drop_rate) ? 1 : TIMEOUT);
	}
}

static void send_batch(int sock, int mode) {
	static unsigned long long seqno = 1;
	int batch_sz = BATCH_SIZE + (rand() % (BATCH_SIZE/2));
	size_t sent_bytes = total_bytes_sent;
	size_t new_bytes = 0;
	static int chk_id = 0;
	int i;
	size_t checkpoint_sz = (mode == 0) ? (CHECKPOINT_SZ / 4) : CHECKPOINT_SZ;

	for (i = 0; i < batch_sz; i++) {
		size_t len = (rand() % MAX_PAYLOAD) + PACKET_HEADER_LEN + 1;
		unsigned char buf[MAX_PACKET_SIZE];
		create_pkt(buf, len, seqno);
		seqno += (len - PACKET_HEADER_LEN);
		rdt_send(buf, len);
		new_bytes += (len - PACKET_HEADER_LEN);
	}
	assert(sent_bytes + new_bytes == total_bytes_sent);

	if (checkpoint_bytes > checkpoint_sz) {
		checkpoint_bytes = 0;
		enable_checkpoint();
		while (checkpoint != CHECKPOINT_DONE) {
			sender_poll(sock, TIMEOUT);
		}

		int thres = 15 + (mode * 15);
		size_t ao = ((total_bytes_sent - total_bytes_created) * 100) / total_bytes_created;

		if (ao > thres) {
			printf("ao: %zd\n", ao);
			printf("Extra byets sent: %zd\n", total_bytes_sent - total_bytes_created);
			test_status = TEST_FAILED;
		}

		if (test_status != TEST_FAILED) {
			printf("[%d] checkpoint successful ao: %zd\n", chk_id++, ao);
		}

		checkpoint = CHECKPOINT_NONE;
		if (chk_id >= MAX_CHECKPOINTS && test_status == NONE) {
			test_status = TEST_PASSED;
		}
	}
}

void test(int sock, int mode) {
	drop_rate = 0;
	send_batch(sock, mode);
	sender_poll(sock, TIMEOUT);
	drop_rate = (mode) ? (5 + (rand() % 6)) : 0;
	send_batch(sock, mode);
	sender_poll(sock, TIMEOUT);
}

static int open_udp_sock()
{
	struct sockaddr_in servaddr;
	int s;
	
	s = socket(AF_INET, SOCK_DGRAM, 0);
	if (s < 0)
	{
		perror("socket creation failed");
		exit(0);
	}

	memset(&servaddr, 0, sizeof(servaddr));
	servaddr.sin_family = AF_INET;
	servaddr.sin_addr.s_addr = INADDR_ANY;
	servaddr.sin_port = htons(S_PORT);

  memset(&cliaddr, 0, sizeof(servaddr));
 	cliaddr.sin_family = AF_INET;
	cliaddr.sin_addr.s_addr = INADDR_ANY;
  cliaddr.sin_port = htons(C_PORT);

	if (bind(s, (const struct sockaddr *)&servaddr, sizeof(servaddr)) < 0)
	{
		perror("bind failed");
		close(s);
		exit(0);
	}
	return s;
}

int main(int argc, char *argv[]) {
	pthread_t t;
	alternet_channel(&t);

	int mode = 0;
	int s;

	srand(time(0));

	if (argc > 1)
	{
		mode = atoi(argv[1]);
		assert(mode == 0 || mode == 1);
	}

	s = open_udp_sock();
	close(s);
	sock = open_udp_sock();

	while (test_status == NONE) {
		test(sock, mode);
	}

	if (test_status == TEST_PASSED) {
		printf("test PASSED\n");
	}
	else {
		printf("test FAILED\n");
	}

	enable_checkpoint();
	pthread_join(t, NULL);

	close(sock);
	return 0;
}
