#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <poll.h>
#include <signal.h>
#include <ifaddrs.h>
#include <net/if.h>
/*
<sys/socket.h>	socket(), bind(), connect(), sendto(), recvfrom(), struct sockaddr
<netinet/in.h>	struct sockaddr_in, struct in_addr, AF_INET, htons()
<arpa/inet.h>	inet_pton(), inet_ntop()
*/

#define DISCOVERY_PORT 5000 //Note: Must be the same for the client
#define BUFFER_SIZE 256
#define MAX_CLIENTS 10 //for pool
#define USERNAME_SIZE 64

typedef struct {
    int socket_fd; //Clients socket                   
    char username[USERNAME_SIZE]; //username 
    char ip[INET_ADDRSTRLEN]; //IPv4
    unsigned short port; //port
    int username_len; //how many characters have arrived so far
    int identified; //has a full username been received
    unsigned short peer_port;
    char registration[USERNAME_SIZE + 16];
    int registration_len;

} Client;

int send_all(int fd, const char *msg, size_t len);
void send_client_list(Client clients[], int client_index);
void broadcast_new_client(Client clients[], int new_client_index);
void broadcast_client_left(Client clients[], int leaving_index);
void address_for(const Client *peer, int recipient_fd, char ip[INET_ADDRSTRLEN]);
void print_server_addresses(void);


int main(void){

    //int user_count = 0;
    //char previous_ip[INET_ADDRSTRLEN]; //TODO
    //unsigned short previous_tcp_port; //TODO
    Client clients[MAX_CLIENTS] = {0}; //client array

    // A send() to a closed connection must return an error, not kill the server
    signal(SIGPIPE, SIG_IGN);
    setvbuf(stdout, NULL, _IONBF, 0);

    //------------------------------------------Setting up the server socket
    char buffer[BUFFER_SIZE];
    int server_socket_fd; //Declaring the socket
    int client_socket_fd; // Declaring the connected socket 
    struct sockaddr_in server_address = {0};  //Declaring the socket's address, it is currently empty
    socklen_t server_addrlen = sizeof(server_address);
    int opt = 1;

    //Creating the socket (file descriptor)
    if((server_socket_fd = socket(AF_INET, SOCK_STREAM, 0)) < 0){ // IPv4, TCP,   //Note: Alternatives - AF_INET6 for ipv6 and SOCK_DGRAM for UDP
        perror("Socket creation failed");
        exit(EXIT_FAILURE);
    }

    //Note: Optional but helps in reuse of address and port. Prevents error such as: “address already in use”.
    if (setsockopt(server_socket_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt))) {
        perror("Error with setsockopt");
        close(server_socket_fd);
        exit(EXIT_FAILURE);
    } 

    //Setting up the address of the current server socket (ip type, ip and port)
    server_address.sin_family = AF_INET; //IP address type - IPv4
    server_address.sin_addr.s_addr = INADDR_ANY; //IP address  //Note: Allows this socket to receive messages sent to this port on any of the machine's local IPv4 addresses.
    server_address.sin_port = htons(DISCOVERY_PORT); //Port  

    //Bind socket to address
    //Note: bind(sockfd, sockaddr *addr, socklen_t addrlen);
    //Note: addr: pointer to a struct sockaddr that contains the IP address and port number to bind the socket
    if (bind(server_socket_fd, (struct sockaddr *)&server_address, server_addrlen) < 0) { 
        perror("Server bind failure!");
        close(server_socket_fd);
        exit(EXIT_FAILURE);
    } 

    //Start waiting for a client to try connecting
    //Note: listen(sockfd, backlog);
    //Note: backlog - the size of the queue holding the pending connections while the server is waiting to accept a connection
    if (listen(server_socket_fd, 3) < 0) {
        perror("Error with listen()");
        close(server_socket_fd);
        exit(EXIT_FAILURE);
    }

    print_server_addresses();
    printf("Waiting for a client to connect...\n");


    // --------------------------------------------------------Setting up the pool

    struct pollfd socket_fd[MAX_CLIENTS + 1]; //An array of sockets
   
    // Listening socket
    socket_fd[0].fd = server_socket_fd;
    socket_fd[0].events = POLLIN; //Events we want to monitor //POLLIN - we want to know when events occur
    socket_fd[0].revents = 0; //Events that actually occurred

    // Client sockets
    for (int i = 1; i <= MAX_CLIENTS; i++) {
        socket_fd[i].fd = -1;  // -1 means unused
        socket_fd[i].events = POLLIN;
        socket_fd[i].revents = 0;
    }


    while(1){

        //pool(array of sockets to monitor, number of entries in array, -1 for waiting until an event occurs)
        int activity = poll(socket_fd, MAX_CLIENTS + 1, -1); //Number of descriptors with events

        if (activity < 0) {
            perror("Poll activity error");
            continue;
        }

        // ------------------------------------- Accepting new clients

        if (socket_fd[0].revents & POLLIN){  //If a new client tries to connect.

            struct sockaddr_in client_address = {0};
            socklen_t client_addrlen = sizeof(client_address);

            /*The server:
            -extracts the first connection request from the queue of pending connections for the listening socket, socket_fd;
            -creates a new connected socket using the accept() function;
            -returns a new file descriptor referring to that new socket;
            In this case, once you accept a client, you move on to communicating with that client.
            If you wait for that client to send something, you cannot return to accept() until you're finished.*/
            //Note: new_socket= accept(sockfd, sockaddr *addr, socklen_t *addrlen);
            client_socket_fd = accept(server_socket_fd, (struct sockaddr*)&client_address, &client_addrlen);

            if(client_socket_fd < 0){
                perror("Error accepting connection");
            } else {
                // Find an unused position in the array
                int i;
                for (i = 1; i <= MAX_CLIENTS; i++) {
                    if (socket_fd[i].fd == -1) { //If the socket for connection is not in use
                        
                        socket_fd[i].fd = client_socket_fd; //Add the new client socket to the array
                        socket_fd[i].revents = 0;
                        clients[i-1].socket_fd = client_socket_fd; //Store the socket to client array
                        clients[i-1].registration_len = 0;
                        clients[i-1].identified = 0;
                        clients[i-1].peer_port = 0;

                        //Convert the ip address into string, store IP address
                        inet_ntop(AF_INET, &client_address.sin_addr, clients[i-1].ip, INET_ADDRSTRLEN); 
                        //Store TCP port
                        clients[i-1].port = ntohs(client_address.sin_port);

                        printf("New client connected!\n");
                        printf("IP: %s\n", clients[i-1].ip);
                        printf("TCP port: %hu\n", clients[i-1].port);

                        if (strncmp(clients[i-1].ip, "127.", 4) == 0) {
                            printf("Local client: other machines will be given this server's network IP for it.\n");
                        }
                        
                        break;
                    }
                }

                if (i > MAX_CLIENTS) {
                    printf("Maximum number of clients reached\n");
                    close(client_socket_fd); 
                } else {
                    printf("New client connected! Socket: %d\n", client_socket_fd);
                }
            }
        }

        //----------------------------------------------Checking messages

        for (int i = 1; i <= MAX_CLIENTS; i++) { 

            if (socket_fd[i].fd == -1) { //If no client is in this position -> continue
                continue; 
            }

            if (socket_fd[i].revents & (POLLIN | POLLHUP | POLLERR)) { //If there is an activity from this client

                //buffer: pointer to the buffer containing the data to be sent.
                //buffer size - subtract 1 for the null terminator at the end
                //valread - number of bytes successfully read into buffer
                ssize_t valread = recv(socket_fd[i].fd, buffer, sizeof(buffer) - 1, 0); //Read the message

                if (valread <= 0) { //If a message was not received
                    if (valread == 0) {
                        printf("Client disconnected: %s\n", clients[i-1].username);                                            
                    } else {
                        perror("Error receiving message. Read() failed.");
                    }

                    if (clients[i-1].identified) {
                        broadcast_client_left(clients, i-1);
                    }

                    close(socket_fd[i].fd); //Close the specific client socket
                    socket_fd[i].fd = -1; //Set the array spot free for other clients
                    memset(&clients[i-1], 0, sizeof(Client)); //Free the position of this client in the client array

                } else { //If a message was received

                    //-------------------------------------Adding usernames to new clients (identifying)
                    if (!clients[i-1].identified) {//If we haven't received the full username yet
                        for (ssize_t j = 0; j < valread; j++) { //For every read byte in valread

                            if (buffer[j] == '\n') { //Marks the end of an username
                                clients[i-1].registration[clients[i-1].registration_len] = '\0';  //Add the null terminator to the end of the username

                                char shared_ip[INET_ADDRSTRLEN];
                                struct in_addr checked_ip;

                                if (sscanf(clients[i-1].registration,"%63[^|]|%hu|%15s",clients[i-1].username,&clients[i-1].peer_port,shared_ip) == 3 &&
                                    inet_pton(AF_INET, shared_ip, &checked_ip) == 1) {

                                    // Use the IP address that the peer shared
                                    snprintf(clients[i-1].ip, INET_ADDRSTRLEN, "%s", shared_ip);

                                    // Usernames must be unique, peers are found by name
                                    int taken = 0;
                                    for (int k = 0; k < MAX_CLIENTS; k++) {
                                        if (clients[k].identified &&
                                            strcmp(clients[k].username, clients[i-1].username) == 0) {
                                            taken = 1;
                                        }
                                    }

                                    if (taken) {
                                        printf("Username already taken: %s\n", clients[i-1].username);
                                        send_all(socket_fd[i].fd, "Username already taken\n", 23);
                                        close(socket_fd[i].fd);
                                        socket_fd[i].fd = -1;
                                        memset(&clients[i-1], 0, sizeof(Client));
                                        break;
                                    }

                                    clients[i-1].identified = 1;
                                    printf("New client: %s\n", clients[i-1].username);
                                    printf("Peer address: %s:%hu\n", clients[i-1].ip, clients[i-1].peer_port);

                                    // Sent once, right after the registration
                                    send_client_list(clients, i-1);
                                    broadcast_new_client(clients, i-1);

                                } else {
                                    printf("Invalid client registration\n");
                                    close(socket_fd[i].fd);
                                    socket_fd[i].fd = -1;
                                    memset(&clients[i-1], 0, sizeof(Client));
                                    break;
                                }

                                break;
                            }

                            if (clients[i-1].registration_len < (int)sizeof(clients[i-1].registration) - 1) {
                                clients[i-1].registration[clients[i-1].registration_len] = buffer[j];
                                clients[i-1].registration_len++;

                            } else {
                                printf("Registration too long\n");
                                close(socket_fd[i].fd);
                                socket_fd[i].fd = -1;
                                memset(&clients[i-1], 0, sizeof(Client));
                                break;
                            }
                        }
                    }
                }
            }
        }

    }



    //Closing the connection socket
    close(client_socket_fd);

    //Closing the server socket
    close(server_socket_fd);
    return 0;
}



int send_all(int client_fd, const char *msg, size_t len) {// the file descriptor, message, full message lenght

    size_t total_sent = 0;
    while (total_sent < len) {

        ssize_t sent = send(client_fd, msg + total_sent, len - total_sent, 0);

        if (sent <= 0) {
            return -1;
        }

        total_sent += sent;
    }

    return 0;
}

void send_client_list(Client clients[], int client_index) {

    char msg[BUFFER_SIZE];
    int client_fd = clients[client_index].socket_fd;

    send_all(client_fd, "LIST\n", 5); // Marks the beginning of the client list.

    for (int j = 0; j < MAX_CLIENTS; j++) {
        if (j == client_index) { // Do not send the client's own information.
            continue;
        }
        
        if (clients[j].identified) { // Only send information about identified clients.
            char ip[INET_ADDRSTRLEN];
            address_for(&clients[j], client_fd, ip);
            snprintf(msg, sizeof(msg), "PEER|%s|%s|%hu\n", clients[j].username, ip, clients[j].peer_port); 
            send_all(client_fd, msg, strlen(msg));
        }
    }

    send_all(client_fd, "END\n", 4); // Marks the end of the client list.
}

void broadcast_new_client(Client clients[], int new_client_index) {

    char msg[BUFFER_SIZE];

    for (int j = 0; j < MAX_CLIENTS; j++) {
        if (j == new_client_index) { //If this is the new client, ignore
            continue;
        }

        if (clients[j].identified) {//Send to all identified clients
            char ip[INET_ADDRSTRLEN];
            address_for(&clients[new_client_index], clients[j].socket_fd, ip);
            snprintf(msg, sizeof(msg), "JOIN|%s|%s|%hu\n", clients[new_client_index].username, ip, clients[new_client_index].peer_port); //
            send_all(clients[j].socket_fd, msg, strlen(msg));
        }
    }
}

void broadcast_client_left(Client clients[], int leaving_index) {

    char msg[BUFFER_SIZE];

    snprintf(msg, sizeof(msg),"LEAVE|%s\n",clients[leaving_index].username);

    for (int j = 0; j < MAX_CLIENTS; j++) {
        if (j == leaving_index) { //Do not anounce to the client who left
            continue;
        }

        if (clients[j].identified) {//Anounce to all identified clients
            send_all(clients[j].socket_fd, msg, strlen(msg));
        }
    }
}

// A client on the server's own machine may connect as 127.x, which other machines cannot reach.
// In that case give the recipient the server's address that the recipient itself connected to.
void address_for(const Client *peer, int recipient_fd, char ip[INET_ADDRSTRLEN]) {

    snprintf(ip, INET_ADDRSTRLEN, "%s", peer->ip);

    if (strncmp(peer->ip, "127.", 4) == 0) {

        struct sockaddr_in local = {0};
        socklen_t len = sizeof(local);

        if (getsockname(recipient_fd, (struct sockaddr *)&local, &len) == 0) {
            inet_ntop(AF_INET, &local.sin_addr, ip, INET_ADDRSTRLEN);
        }
    }
}

// Print the server's own network addresses, so nobody has to look them up
void print_server_addresses(void) {

    struct ifaddrs *list;

    if (getifaddrs(&list) < 0) {
        perror("Could not list network addresses");
        return;
    }

    for (struct ifaddrs *item = list; item != NULL; item = item->ifa_next) {

        if (item->ifa_addr == NULL || item->ifa_addr->sa_family != AF_INET ||
            (item->ifa_flags & IFF_LOOPBACK)) {
            continue;
        }

        char ip[INET_ADDRSTRLEN];
        struct sockaddr_in *address = (struct sockaddr_in *)item->ifa_addr;

        inet_ntop(AF_INET, &address->sin_addr, ip, sizeof(ip));
        printf("Start chats with: ./chat %s   (%s)\n", ip, item->ifa_name);
    }

    freeifaddrs(list);
}