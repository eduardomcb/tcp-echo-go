package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	var port string
	flag.StringVar(&port, "port", DefaultPort, "Porta do servidor")
	flag.StringVar(&port, "p", DefaultPort, "Porta do servidor (forma curta)")
	flag.Parse()

	if port == "" {
		fmt.Printf("Uso: %s -port=<porta> ou %s -p <porta>\n", os.Args[0], os.Args[0])
		fmt.Printf("Exemplo: %s -port=8080\n", os.Args[0])
		os.Exit(1)
	}

	server := NewServer(port)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		sig := <-sigChan
		log.Printf("Recebido sinal %v, iniciando shutdown...", sig)
		cancel()
		server.Shutdown()
	}()

	if err := server.Start(ctx); err != nil {
		log.Fatalf("Erro ao iniciar servidor: %v", err)
	}

	<-ctx.Done()
	log.Println("Servidor encerrado")
}
