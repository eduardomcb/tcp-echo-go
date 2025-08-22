package main

import "time"

const (
	DefaultPort       = "8080"
	MaxMessageSize    = 1024 * 64
	ConnectionTimeout = 30 * time.Second
	ReadWriteTimeout  = 10 * time.Second
	ShutdownTimeout   = 5 * time.Second
)
