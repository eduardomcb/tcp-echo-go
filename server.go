package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strings"
	"sync"
	"time"
)

type Server struct {
	port     string
	listener net.Listener
	wg       sync.WaitGroup
	shutdown chan struct{}
	logger   *log.Logger
}

func NewServer(port string) *Server {
	return &Server{
		port:     port,
		shutdown: make(chan struct{}),
		logger:   log.New(os.Stdout, "[DUDU-TCP-SERVER]", log.LstdFlags|log.Lshortfile),
	}
}

func (s *Server) Start(ctx context.Context) error {
	listener, err := net.Listen("tcp", ":"+s.port)
	if err != nil {
		return fmt.Errorf("falha ao criar listener: %w", err)
	}

	s.listener = listener
	s.logger.Printf("Servidor iniciado em %s", listener.Addr().String())

	go s.acceptConnections(ctx)

	return nil
}

func (s *Server) acceptConnections(ctx context.Context) {
	defer s.listener.Close()

	for {
		select {
		case <-ctx.Done():
			s.logger.Println("Parando servidor...")
			return
		case <-s.shutdown:
			return
		default:
		}

		if tcpListener, ok := s.listener.(*net.TCPListener); ok {
			tcpListener.SetDeadline(time.Now().Add(1 * time.Second))
		}

		conn, err := s.listener.Accept()
		if err != nil {
			if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				continue
			}
			if !strings.Contains(err.Error(), "use of closed network connection") {
				s.logger.Printf("Erro ao aceitar conexão: %v", err)
			}
			continue
		}

		s.wg.Add(1)
		go s.handleConnection(ctx, conn)
	}
}

func (s *Server) handleConnection(ctx context.Context, conn net.Conn) {
	defer s.wg.Done()
	defer func() {
		if err := conn.Close(); err != nil {
			s.logger.Printf("Erro ao fechar conexão: %v", err)
		}
	}()

	conn.SetDeadline(time.Now().Add(ConnectionTimeout))

	clientAddr := conn.RemoteAddr().String()
	s.logger.Printf("Nova conexão de %s", clientAddr)

	reader := bufio.NewReader(conn)

	for {
		select {
		case <-ctx.Done():
			s.logger.Printf("Encerrando conexão com %s (shutdown)", clientAddr)
			return
		default:
		}

		conn.SetReadDeadline(time.Now().Add(ReadWriteTimeout))

		limitedReader := &io.LimitedReader{R: reader, N: MaxMessageSize}

		message, err := bufio.NewReader(limitedReader).ReadString('\n')
		if err != nil {
			if err == io.EOF {
				s.logger.Printf("Cliente %s desconectou", clientAddr)
			} else if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				s.logger.Printf("Timeout de leitura para cliente %s", clientAddr)
			} else {
				s.logger.Printf("Erro ao ler dados de %s: %v", clientAddr, err)
			}
			return
		}

		message = strings.TrimSpace(message)

		if message == "" {
			continue
		}

		s.logger.Printf("Recebido de %s: %s", clientAddr, message)

		if strings.ToLower(message) == "quit" || strings.ToLower(message) == "exit" {
			response := "Encerrando conexão. Tchau!\n"
			s.writeResponse(conn, response, clientAddr)
			return
		}

		response := fmt.Sprintf("Echo: %s\n", message)

		if err := s.writeResponse(conn, response, clientAddr); err != nil {
			return
		}
	}
}

func (s *Server) writeResponse(conn net.Conn, response, clientAddr string) error {
	conn.SetWriteDeadline(time.Now().Add(ReadWriteTimeout))

	s.logger.Printf("Enviando para %s: %s", clientAddr, strings.TrimSpace(response))

	_, err := conn.Write([]byte(response))
	if err != nil {
		s.logger.Printf("Erro ao escrever dados para %s: %v", clientAddr, err)
		return err
	}

	return nil
}

func (s *Server) Shutdown() {
	s.logger.Println("Iniciando shutdown graceful...")

	close(s.shutdown)

	if s.listener != nil {
		s.listener.Close()
	}

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		s.logger.Println("Todas as conexões foram encerradas")
	case <-time.After(ShutdownTimeout):
		s.logger.Println("Timeout no shutdown - forçando encerramento")
	}
}
