chat: chat.c
	gcc -Wall -Wextra -fmax-errors=10 -std=c17 chat.c -o chat
server: server.c
	gcc -Wall -Wextra -fmax-errors=10 -std=c17 server.c -o server