all: server chat
chat: chat.c
	gcc -Wall -Wextra -fmax-errors=10 chat.c -o chat
server: server.c
	gcc -Wall -Wextra -fmax-errors=10 server.c -o server
clean: 
	rm -f server chat