#include <netinet/in.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>
#include <time.h>
#include <errno.h>
#include <arpa/inet.h>

#define PEER_PORT 8081 // For peer-to-peer communication
#define SERVER_IP "127.0.0.1" //TODO - 
#define SERVER_PORT 5000 // For the server to discover the client, send informaiton about other clients
#define BUFFER_SIZE 256
#define USERNAME_SIZE 64
#define MAX_PEERS 10

typedef struct {
    char username[USERNAME_SIZE];
    char ip[INET_ADDRSTRLEN];
    int socket_fd;  // TCP connection to this peer
    int connected;  // Whether a TCP connection exists
    unsigned short peer_port;
    char inbox[BUFFER_SIZE]; // Partial line received from this peer
    int inbox_len;
} Peer;

int connect_to_peer(Peer *peer, const char *my_username);
int accept_peer_connection(int peer_listen_fd);
int find_peer(Peer peers[], const char *username);
int find_free_peer_slot(Peer peers[]);
int add_peer(Peer peers[], int *peer_count, const char *username, const char *ip, unsigned short port);
void process_server_message(char *message,Peer peers[],int *peer_count,const char *my_username,struct pollfd fds[]);
int send_all(int fd, const char *msg, size_t len);
void handle_user_input(char *line, Peer peers[]);
void disconnect_peer(Peer peers[], struct pollfd fds[], int index);

int main(int argc, char **argv){ //TODO int argc, char **argv

    // Usage: ./chat [server_ip] [peer_port]
    const char *server_ip = argc > 1 ? argv[1] : SERVER_IP;
    int my_peer_port = argc > 2 ? atoi(argv[2]) : PEER_PORT;

    if (my_peer_port <= 0 || my_peer_port > 65535) {
        printf("Invalid peer port\n");
        exit(EXIT_FAILURE);
    }

    // A send() to a closed connection must return an error, not kill the program
    signal(SIGPIPE, SIG_IGN);

    // No stdio buffering, so that poll() and read() see all of the keyboard input
    setvbuf(stdin, NULL, _IONBF, 0);
    setvbuf(stdout, NULL, _IONBF, 0);

    //--------------------------------Creating the username

    //Getting the username at the beginning of the session
    char username[USERNAME_SIZE] = "Anonymous";
    printf("Enter your username: ");
    if (scanf("%49s", username) != 1 || strchr(username, '|')) {
        printf("Invalid username\n");
        exit(EXIT_FAILURE);
    }

    // Discard the rest of the username line
    int ch;
    while ((ch = getchar()) != '\n' && ch != EOF) {
    }

    //--------------------------------Creating a peer listening port

    int peer_socket_fd;
    struct sockaddr_in peer_address = {0};
    int opt = 1;

    //Creating the socket (file descriptor)
    if((peer_socket_fd = socket(AF_INET, SOCK_STREAM, 0)) < 0){ // IPv4, TCP,   //Note: Alternatives - AF_INET6 for ipv6 and SOCK_DGRAM for UDP
        perror("Socket creation failed");
        exit(EXIT_FAILURE);
    }

    //Note: Optional but helps in reuse of address and port. Prevents error such as: “address already in use”.
    if (setsockopt(peer_socket_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt))) {
        perror("Error with setsockopt");
        close(peer_socket_fd);
        exit(EXIT_FAILURE);
    } 

    //Setting up the address of the current client socket (ip type, ip and port)
    peer_address.sin_family = AF_INET; //IP address type - IPv4
    peer_address.sin_addr.s_addr = INADDR_ANY; //IP address  //Note: Allows this socket to receive messages sent to this port on any of the machine's local IPv4 addresses.
    peer_address.sin_port = htons(my_peer_port); //Port  

    //Bind socket to address
    //Note: bind(sockfd, sockaddr *addr, socklen_t addrlen);
    //Note: addr: pointer to a struct sockaddr that contains the IP address and port number to bind the socket
    //If no port was given and this one is taken (second chat on the same machine), try the next one
    int bind_status;
    while ((bind_status = bind(peer_socket_fd, (struct sockaddr *)&peer_address, sizeof(peer_address))) < 0 &&
           argc <= 2 && errno == EADDRINUSE && my_peer_port < PEER_PORT + MAX_PEERS) {
        peer_address.sin_port = htons(++my_peer_port);
    }
    if (bind_status < 0) { 
        perror("Server bind failure!");
        close(peer_socket_fd);
        exit(EXIT_FAILURE);
    } 

    //Start waiting for a peer to try connecting
    //Note: listen(sockfd, backlog);
    //Note: backlog - the size of the queue holding the pending connections while the client is waiting to accept a connection
    if (listen(peer_socket_fd, MAX_PEERS) < 0) {
        perror("Peer error with listen()");
        close(peer_socket_fd);
        exit(EXIT_FAILURE);
    }

    //----------------------------------Creating a connection with the server

    int network_socket_fd; //Declaring the socket
    int peer_listen_fd = peer_socket_fd;
    struct sockaddr_in server_address = {0};

    char buffer[BUFFER_SIZE]; 
    char registration_msg[BUFFER_SIZE];
    int registration_msg_len = 0;
    char message[BUFFER_SIZE];
    int message_len = 0;
    char input_line[BUFFER_SIZE];
    int input_len = 0;

    Peer peers[MAX_PEERS] = {0};
    int peer_count = 0;
    for (int i = 0; i < MAX_PEERS; i++) {
        peers[i].socket_fd = -1;
    }

    //Creating the client socket (file descriptor)
    if((network_socket_fd = socket(AF_INET, SOCK_STREAM, 0)) < 0){ // IPv4, TCP,   //Note: Alternatives - AF_INET6 for ipv6 and SOCK_DGRAM for UDP
        perror("Socket creation failed");
        exit(EXIT_FAILURE);
    }

    //Configuring the address of the current server (ip type, ip and port)
    server_address.sin_family = AF_INET; //IP address type - IPv4
    server_address.sin_port = htons(SERVER_PORT); //Server port  //htons converts port number to network byte order
    //server_address.sin_addr
    //Converting an IP address from a string (server_ip) into binary
    if (inet_pton(AF_INET, server_ip, &server_address.sin_addr) <= 0) {
        printf("\nInvalid address/ Address not supported \n");
        close(network_socket_fd);
        exit(EXIT_FAILURE);
    }

    //connect(sockfd, sockaddr *addr, socklen_t addrlen);
    //addr: pointer to struct sockaddr containing the server's IP address and port number.
    //addrlen: size of the addr.
    int connection_status = connect(network_socket_fd, (struct sockaddr*)&server_address, sizeof(server_address));
    if (connection_status < 0) {
        printf("\nConnection Failed. Maybe the server is not up? - check it \n");
        close(network_socket_fd);
        exit(EXIT_FAILURE);
    }
    printf("Connected to a server.\n");

    //--------------------------------Creating a connection pool
    struct pollfd fds[MAX_PEERS + 3];
    
    // Discovery server socket
    fds[0].fd = network_socket_fd;
    fds[0].events = POLLIN;

    // Peer listening socket
    fds[1].fd = peer_listen_fd;
    fds[1].events = POLLIN;

    for (int i = 0; i < MAX_PEERS; i++) {
        fds[i + 2].fd = -1; //Not in use
        fds[i + 2].events = POLLIN; //Inform about events
        fds[i + 2].revents = 0;
    }

    // Keyboard input (last position, so the peer positions stay the same)
    fds[MAX_PEERS + 2].fd = STDIN_FILENO;
    fds[MAX_PEERS + 2].events = POLLIN;

    //---------------------------------------Exchanging information with the server

    //Find out our own IP address: the local address of the connection to the server
    struct sockaddr_in my_address = {0};
    socklen_t my_addrlen = sizeof(my_address);
    char my_ip[INET_ADDRSTRLEN];

    if (getsockname(network_socket_fd, (struct sockaddr *)&my_address, &my_addrlen) < 0) {
        perror("Could not find own IP address");
        close(network_socket_fd);
        exit(EXIT_FAILURE);
    }
    inet_ntop(AF_INET, &my_address.sin_addr, my_ip, sizeof(my_ip));
    printf("My address: %s:%d\n", my_ip, my_peer_port);

    //-----------Registration message
    //Formats the username message
    snprintf(registration_msg, sizeof(registration_msg),"%s|%d|%s\n", username, my_peer_port, my_ip); //Alice|8080\n
    send_all(network_socket_fd, registration_msg, strlen(registration_msg)); //Sends the message to server

    printf("Type a message to send it to everyone, @name message for one peer, /peers or /quit\n");

    
    while (1) {

        int poll_count = poll(fds, MAX_PEERS + 3, -1);

        if (poll_count < 0) {
            perror("Poll failed");
            break;
        }

        //--------------------------Receive messages from discovery server

        if (fds[0].revents & POLLIN) {

            char server_buffer[BUFFER_SIZE];

            ssize_t valread = recv(network_socket_fd, server_buffer,sizeof(server_buffer), 0); 

            if (valread <= 0) {
                printf("Discovery server disconnected\n");
                close(network_socket_fd);

                // Keep running: peer connections are direct and do not need the server
                network_socket_fd = -1;
                fds[0].fd = -1;      // poll() ignores negative descriptors
                fds[0].revents = 0;
                message_len = 0;     // Drop any half-received server message
                valread = 0;         // Nothing from the server to process below
                printf("You can keep chatting with connected peers. New users cannot be discovered.\n");
            }

            for (ssize_t j = 0; j < valread; j++) {

                if (server_buffer[j] == '\n') {
                    message[message_len] = '\0';
                    process_server_message(message, peers, &peer_count,username,fds);
                    message_len = 0;
                }

                else if (message_len < BUFFER_SIZE - 1) {
                    message[message_len++] = server_buffer[j];
                }

                else {

                    printf("Server message too long\n");
                    message_len = 0;
                }
            }
        }


        /* --------------------------------------------------
        2. ACCEPT INCOMING PEER CONNECTIONS
        -------------------------------------------------- */

        if (fds[1].revents & POLLIN) {

            struct sockaddr_in incoming_address = {0};
            socklen_t incoming_addrlen = sizeof(incoming_address);

            int new_peer_fd = accept(peer_listen_fd,
                                    (struct sockaddr *)&incoming_address,
                                    &incoming_addrlen);

            if (new_peer_fd < 0) {

                perror("Peer accept failed");

            }

            else {

                char hello_buffer[USERNAME_SIZE + 16];
                int hello_len = 0;
                int valid_hello = 0;

                /*
                * Read the incoming HELLO message.
                * Expected format: HELLO|username\n
                */

                while (hello_len < (int)sizeof(hello_buffer) - 1) {

                    char c;

                    ssize_t received = recv(new_peer_fd, &c, 1, 0);

                    if (received <= 0) {
                        break;
                    }

                    if (c == '\n') {

                        hello_buffer[hello_len] = '\0';
                        valid_hello = 1;
                        break;

                    }

                    hello_buffer[hello_len++] = c;
                }


                if (!valid_hello) {

                    printf("Invalid or incomplete peer handshake\n");
                    close(new_peer_fd);

                }

                else {

                    char message_type[16];
                    char incoming_username[USERNAME_SIZE];

                    if (sscanf(hello_buffer,
                            "%15[^|]|%63s",
                            message_type,
                            incoming_username) == 2 &&
                        strcmp(message_type, "HELLO") == 0) {

                        int index = find_peer(peers, incoming_username);

                        // Over a network the HELLO can arrive before the server's message
                        if (index < 0) {
                            char incoming_ip[INET_ADDRSTRLEN];
                            inet_ntop(AF_INET, &incoming_address.sin_addr,
                                      incoming_ip, sizeof(incoming_ip));
                            index = add_peer(peers, &peer_count,
                                             incoming_username, incoming_ip, PEER_PORT);
                        }

                        if (index < 0) {

                            printf("Unknown peer: %s\n", incoming_username);
                            close(new_peer_fd);

                        }

                        else if (peers[index].connected) {

                            printf("Already connected to %s\n",
                                incoming_username);

                            close(new_peer_fd);

                        }

                        else {

                            peers[index].socket_fd = new_peer_fd;
                            peers[index].connected = 1;

                            fds[index + 2].fd = new_peer_fd;
                            fds[index + 2].events = POLLIN;
                            fds[index + 2].revents = 0;

                            printf("Accepted connection from %s\n",
                                peers[index].username);
                        }

                    }

                    else {

                        printf("Invalid peer handshake\n");
                        close(new_peer_fd);

                    }
                }
            }
        }


        /* --------------------------------------------------
        3. RECEIVE MESSAGES FROM CONNECTED PEERS
        -------------------------------------------------- */

        for (int i = 0; i < MAX_PEERS; i++) {

            int peer_fd = fds[i + 2].fd;

            if (peer_fd < 0) {
                continue;
            }

            if (fds[i + 2].revents & POLLIN) {

                char peer_buffer[BUFFER_SIZE];

                ssize_t valread = recv(peer_fd,
                                    peer_buffer,
                                    sizeof(peer_buffer) - 1,
                                    0);

                if (valread <= 0) {

                    printf("Peer %s disconnected\n", peers[i].username);

                    disconnect_peer(peers, fds, i);

                    /* Keep the peer's username and address.
                    They may reconnect later. */

                }

                else {

                    // TCP is a stream: print only complete lines
                    for (ssize_t j = 0; j < valread; j++) {

                        if (peer_buffer[j] != '\n') {
                            peers[i].inbox[peers[i].inbox_len++] = peer_buffer[j];
                        }

                        if (peer_buffer[j] == '\n' ||
                            peers[i].inbox_len == BUFFER_SIZE - 1) {

                            peers[i].inbox[peers[i].inbox_len] = '\0';

                            printf("%s: %s\n",
                                peers[i].username,
                                peers[i].inbox);

                            peers[i].inbox_len = 0;
                        }
                    }
                }
            }


            /* Handle errors or a peer closing its connection. */

            else if (fds[i + 2].revents & (POLLHUP | POLLERR | POLLNVAL)) {

                printf("Connection with %s lost\n", peers[i].username);

                disconnect_peer(peers, fds, i);
            }
        }


        /* --------------------------------------------------
        4. HANDLE DISCOVERY SERVER DISCONNECTION
        -------------------------------------------------- */

        if (fds[0].revents & (POLLHUP | POLLERR | POLLNVAL)) {

            printf("Discovery server connection lost\n");

            close(network_socket_fd);

            // Same as above: stop watching the server, but stay in the chat
            network_socket_fd = -1;
            fds[0].fd = -1;
            fds[0].revents = 0;
        }


        /* --------------------------------------------------
        5. SEND WHAT THE USER TYPED TO THE PEERS
        -------------------------------------------------- */

        if (fds[MAX_PEERS + 2].revents & (POLLIN | POLLHUP)) {

            ssize_t valread = read(STDIN_FILENO, buffer, sizeof(buffer));

            if (valread <= 0) { // Ctrl+D
                break;
            }

            int quit = 0;

            for (ssize_t j = 0; j < valread && !quit; j++) {

                if (buffer[j] == '\n') {
                    input_line[input_len] = '\0';
                    input_len = 0;

                    if (strcmp(input_line, "/quit") == 0) {
                        quit = 1;
                    } else {
                        handle_user_input(input_line, peers);
                    }
                }

                else if (input_len < BUFFER_SIZE - 2) {
                    input_line[input_len++] = buffer[j];
                }
            }

            if (quit) {
                break;
            }
        }
    }


    //Closing the socket
    if (network_socket_fd >= 0) { // It is already closed if the server went down
        close(network_socket_fd);
    }
    return 0;
}


int connect_to_peer(Peer *peer, const char *my_username) {

    int peer_fd;

    struct sockaddr_in peer_address = {0};

    peer_fd = socket(AF_INET, SOCK_STREAM, 0);

    if (peer_fd < 0) {
        perror("Peer socket creation failed");
        return -1;
    }

    peer_address.sin_family = AF_INET;
    peer_address.sin_port = htons(peer->peer_port);

    if (inet_pton(AF_INET, peer->ip,
                  &peer_address.sin_addr) <= 0) {

        perror("Invalid peer IP");
        close(peer_fd);
        return -1;
    }

    if (connect(peer_fd, (struct sockaddr *)&peer_address,
                sizeof(peer_address)) < 0) {

        perror("Peer connection failed");
        close(peer_fd);
        return -1;
    }

    // Identify ourselves to the peer.
    char hello_msg[USERNAME_SIZE + 16];

    snprintf(hello_msg, sizeof(hello_msg),
             "HELLO|%s\n", my_username);

    if (send_all(peer_fd, hello_msg, strlen(hello_msg)) < 0) {

        perror("Handshake send failed");
        close(peer_fd);
        return -1;
    }

    printf("Connected to %s\n", peer->username);

    return peer_fd;
}

int accept_peer_connection(int peer_listen_fd) {

    struct sockaddr_in peer_address = {0};
    socklen_t addrlen = sizeof(peer_address);

    int peer_fd = accept(peer_listen_fd,(struct sockaddr *)&peer_address,&addrlen);

    if (peer_fd < 0) {
        perror("Peer accept failed");
        return -1;
    }

    printf("Incoming peer connection accepted!\n");

    return peer_fd;
}

int find_peer(Peer peers[], const char *username) {

    for (int i = 0; i < MAX_PEERS; i++) {

        if (strcmp(peers[i].username, username) == 0) {
            return i;
        }
    }

    return -1;
}

int find_free_peer_slot(Peer peers[]) {

    for (int i = 0; i < MAX_PEERS; i++) {

        if (peers[i].username[0] == '\0') {
            return i;
        }
    }

    return -1;
}

int add_peer(Peer peers[], int *peer_count, const char *username, const char *ip, unsigned short port) {

    // Check whether this peer is already stored.
    int index = find_peer(peers, username);

    if (index >= 0) {
        return index;
    }

    // Find an available position.
    index = find_free_peer_slot(peers);

    if (index < 0) {
        printf("Maximum number of peers reached\n");
        return -1;
    }

    // Store peer information.
    snprintf(peers[index].username, USERNAME_SIZE,
             "%s", username);

    snprintf(peers[index].ip, INET_ADDRSTRLEN,
             "%s", ip);

    peers[index].peer_port = port;

    peers[index].socket_fd = -1;
    peers[index].connected = 0;

    (*peer_count)++;

    printf("Discovered peer: %s (%s:%hu)\n",
           peers[index].username,
           peers[index].ip,
           peers[index].peer_port);

    return index;
}

void process_server_message(char *message,Peer peers[],int *peer_count,const char *my_username,struct pollfd fds[]) {
    if (strcmp(message, "LIST") == 0 ||
        strcmp(message, "END") == 0) {
        return;
    }

    char type[16];
    char peer_username[USERNAME_SIZE];
    char peer_ip[INET_ADDRSTRLEN];
    unsigned short peer_port;

    // PEER or JOIN message.
    if (sscanf(message, "%15[^|]|%63[^|]|%15[^|]|%hu",
               type, peer_username, peer_ip, &peer_port) == 4) {

        if (strcmp(type, "PEER") == 0 ||
            strcmp(type, "JOIN") == 0) {

            // Add peer if not already present.
            int index = add_peer(peers, peer_count,
                                 peer_username, peer_ip, peer_port);

            if (index < 0) {
                return;
            }

            // Do not connect if already connected.
            if (peers[index].connected) {
                return;
            }

            // Alphabetically smaller username initiates.
            if (strcmp(my_username, peer_username) < 0) {

                peers[index].socket_fd =
                    connect_to_peer(&peers[index], my_username);

                if (peers[index].socket_fd >= 0) {

                    peers[index].connected = 1;

                    // Add socket to poll array.
                    fds[index + 2].fd = peers[index].socket_fd;
                    fds[index + 2].events = POLLIN;
                    fds[index + 2].revents = 0;
                }
            }

            return;
        }
    }

    // LEAVE message.
    if (sscanf(message, "LEAVE|%63s", peer_username) == 1) {

        int index = find_peer(peers, peer_username);

        if (index >= 0) {

            printf("Peer left: %s\n", peers[index].username);

            // Close existing connection, if any.
            if (peers[index].socket_fd >= 0) {
                close(peers[index].socket_fd);
            }

            // Free poll slot.
            fds[index + 2].fd = -1;
            fds[index + 2].revents = 0;

            // Clear peer information.
            memset(&peers[index], 0, sizeof(Peer));
            peers[index].socket_fd = -1;

            (*peer_count)--;
        }

        return;
    }

    printf("Unknown server message: %s\n", message);
}

int send_all(int fd, const char *msg, size_t len) {

    size_t total_sent = 0;

    while (total_sent < len) {

        ssize_t sent = send(fd, msg + total_sent, len - total_sent, 0);

        if (sent <= 0) {
            return -1;
        }

        total_sent += sent;
    }

    return 0;
}

void handle_user_input(char *line, Peer peers[]) {

    if (line[0] == '\0') {
        return;
    }

    // List the known peers.
    if (strcmp(line, "/peers") == 0) {

        for (int i = 0; i < MAX_PEERS; i++) {
            if (peers[i].username[0] != '\0') {
                printf("%s (%s:%hu) %s\n",
                       peers[i].username, peers[i].ip, peers[i].peer_port,
                       peers[i].connected ? "connected" : "not connected");
            }
        }
        return;
    }

    const char *target = NULL;
    char *text = line;

    // Private message: @name message
    if (line[0] == '@') {

        char *space = strchr(line, ' ');

        if (space == NULL) {
            printf("Usage: @name message\n");
            return;
        }

        *space = '\0';
        target = line + 1;
        text = space + 1;
    }

    char msg[BUFFER_SIZE + 16];

    snprintf(msg, sizeof(msg), "%s%s\n", target ? "(private) " : "", text);

    int sent_count = 0;

    for (int i = 0; i < MAX_PEERS; i++) {

        if (!peers[i].connected ||
            (target && strcmp(peers[i].username, target) != 0)) {
            continue;
        }

        if (send_all(peers[i].socket_fd, msg, strlen(msg)) == 0) {
            sent_count++;
        } else {
            printf("Could not send to %s\n", peers[i].username);
        }
    }

    if (sent_count == 0) {
        printf("Message not sent: no matching connected peer\n");
    }
}

void disconnect_peer(Peer peers[], struct pollfd fds[], int index) {

    close(fds[index + 2].fd);

    fds[index + 2].fd = -1;
    fds[index + 2].revents = 0;

    peers[index].socket_fd = -1;
    peers[index].connected = 0;
    peers[index].inbox_len = 0;
}