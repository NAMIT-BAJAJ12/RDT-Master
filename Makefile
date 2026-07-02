
default: sender receiver

receiver: receiver.c receiver_helper.c receiver.h config.h
	gcc -Wall -Werror -O3 -o $@ receiver.c receiver_helper.c -lpthread

sender: sender.c sender_helper.c sender.h config.h
	gcc -Wall -Werror -O3 -o $@ sender.c sender_helper.c -lpthread

clean:
	rm -f receiver sender
