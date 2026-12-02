package main

import (
	"bufio"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	tcpPort = ":9000"
	udpPort = ":9001"
)

const helpText = "Доступні команди: ECHO <текст>, TIME, MSG <текст> (або BROADCAST <текст>), QUIT (або CLOSE)"

type Server struct {
	mu           sync.Mutex
	clients      map[net.Conn]string
	shuttingDown bool
	wg           sync.WaitGroup
}

func NewServer() *Server {
	return &Server{clients: make(map[net.Conn]string)}
}

func send(conn net.Conn, text string) {
	conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
	fmt.Fprintf(conn, "%s\n", text)
}

func (s *Server) addClient(conn net.Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.clients[conn] = conn.RemoteAddr().String()
}

func (s *Server) removeClient(conn net.Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.clients, conn)
}

func (s *Server) broadcast(text string, except net.Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for conn := range s.clients {
		if conn != except {
			send(conn, text)
		}
	}
}

func (s *Server) handleConnection(conn net.Conn) {
	defer s.wg.Done()
	addr := conn.RemoteAddr().String()

	s.addClient(conn)
	fmt.Printf("[ПІДКЛЮЧЕННЯ] Новий клієнт підключився: %s\n", addr)

	defer func() {
		s.removeClient(conn)
		conn.Close()

		s.mu.Lock()
		stopping := s.shuttingDown
		s.mu.Unlock()
		if !stopping {
			fmt.Printf("[ПІДКЛЮЧЕННЯ] Клієнт відключився: %s\n", addr)
			s.broadcast("[СИСТЕМА] Клієнт відключився: "+addr, nil)
		}
	}()

	send(conn, "[СЕРВЕР] Ласкаво просимо до мережевого сервісу диспетчеризації!")
	s.broadcast("[СИСТЕМА] Підключився новий клієнт: "+addr, conn)

	reader := bufio.NewReader(conn)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return
		}
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}

		parts := strings.SplitN(line, " ", 2)
		cmd := strings.ToUpper(parts[0])
		arg := ""
		if len(parts) > 1 {
			arg = strings.TrimSpace(parts[1])
		}

		switch cmd {
		case "ECHO":
			send(conn, "[ECHO]: "+arg)
		case "TIME":
			send(conn, "[TIME]: "+time.Now().Format(time.RFC3339))
		case "MSG", "BROADCAST":
			if arg == "" {
				send(conn, "[ПОМИЛКА] Вкажіть текст повідомлення")
				continue
			}
			fmt.Printf("[РОЗСИЛКА] Від %s -> %q\n", addr, arg)
			s.broadcast(fmt.Sprintf("[СПОВІЩЕННЯ від %s]: %s", addr, arg), conn)
		case "QUIT", "CLOSE":
			send(conn, "[СЕРВЕР] До побачення!")
			return
		default:
			send(conn, "[ПОМИЛКА] Невідома команда. "+helpText)
		}
	}
}

func (s *Server) listenUDP(pc net.PacketConn) {
	defer s.wg.Done()
	buffer := make([]byte, 1024)
	for {
		n, addr, err := pc.ReadFrom(buffer)
		if err != nil {
			return
		}
		data := strings.TrimSpace(string(buffer[:n]))
		fmt.Printf("[UDP ТЕЛЕМЕТРІЯ] Отримано %d байт від %s -> %q\n", n, addr, data)
		s.broadcast(fmt.Sprintf("[TELEMETRY from %s]: %s", addr, data), nil)
	}
}

func (s *Server) shutdown() {
	s.mu.Lock()
	s.shuttingDown = true
	count := len(s.clients)
	for conn := range s.clients {
		send(conn, "[СИСТЕМА]: SERVER_SHUTTING_DOWN")
		conn.Close()
	}
	s.mu.Unlock()
	fmt.Printf("[СЕРВЕР] Сповіщено активних клієнтів: %d. З'єднання безпечно закриті.\n", count)
}

func main() {
	server := NewServer()

	fmt.Println("=== Мережевий сервіс диспетчеризації (TCP: 9000, UDP: 9001) ===")

	listener, err := net.Listen("tcp", tcpPort)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("[СЕРВЕР] TCP-слухач успішно відкрито на порту 9000")

	packetConn, err := net.ListenPacket("udp", udpPort)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("[СЕРВЕР] UDP-слухач телеметрії відкрито на порту 9001")

	server.wg.Add(1)
	go server.listenUDP(packetConn)

	acceptDone := make(chan struct{})
	go func() {
		defer close(acceptDone)
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			server.wg.Add(1)
			go server.handleConnection(conn)
		}
	}()

	stopChan := make(chan os.Signal, 1)
	signal.Notify(stopChan, os.Interrupt, syscall.SIGTERM)
	<-stopChan

	fmt.Println("\n[СЕРВЕР] Отримано сигнал завершення роботи. Запуск Graceful Shutdown...")
	listener.Close()
	packetConn.Close()
	<-acceptDone
	server.shutdown()
	server.wg.Wait()
	fmt.Println("[СЕРВЕР] Роботу сервера успішно завершено.")
}
