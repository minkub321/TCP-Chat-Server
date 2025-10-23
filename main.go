 
package main

import (
	"bufio"   
	"fmt"
	"log"
	"net"     
	"strings"
	"sync"  
)


var (

	clients = make(map[net.Conn]string) 
	mutex   = &sync.Mutex{}

	
	broadcast = make(chan string)
)

func handleMessages() {
	log.Println("Chat Hub (TCP) is running...")
	for {
		
		msg := <-broadcast

	
		mutex.Lock()
		for conn, name := range clients {
		
			_, err := conn.Write([]byte(msg + "\n")) 
			if err != nil {
			
				log.Printf("Error writing to %s: %v", name, err)
			
			}
		}
		mutex.Unlock() 
	}
}


func handleConnection(conn net.Conn) {
	
	defer conn.Close() 

	
	reader := bufio.NewReader(conn)

	
	conn.Write([]byte("Welcome! Please enter your name: "))
	name, err := reader.ReadString('\n')
	if err != nil {
		log.Println("Failed to read name:", err)
		return
	}
	name = strings.TrimSpace(name)


	mutex.Lock()
	clients[conn] = name
	mutex.Unlock()


	log.Printf("Client connected: %s (%s)", name, conn.RemoteAddr())
	broadcast <- fmt.Sprintf("--- %s has joined the chat. ---", name)


	for {
	
		msg, err := reader.ReadString('\n') 
		if err != nil {
		
			break 
		}

		broadcast <- fmt.Sprintf("%s: %s", name, strings.TrimSpace(msg))
	}


	mutex.Lock()
	delete(clients, conn)
	mutex.Unlock()

	
	log.Printf("Client disconnected: %s", name)
	broadcast <- fmt.Sprintf("--- %s has left the chat. ---", name)
}



func main() {
	port := ":8080"
	log.Printf("Starting TCP Chat Server on port %s", port)

	
	listener, err := net.Listen("tcp", port)
	if err != nil {
		log.Fatalf("Failed to start server: %v", err)
	}
	defer listener.Close()

	
	go handleMessages()


	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Printf("Failed to accept connection: %v", err)
			continue 
		}

		
		go handleConnection(conn)
	}
}