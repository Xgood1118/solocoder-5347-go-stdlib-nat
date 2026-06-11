package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"nat-traversal/internal/client"
	"nat-traversal/internal/protocol"
)

type tunnelFlags []string

func (t *tunnelFlags) String() string {
	return strings.Join(*t, ",")
}

func (t *tunnelFlags) Set(value string) error {
	*t = append(*t, value)
	return nil
}

func main() {
	serverAddr := flag.String("server", "localhost:7000", "server control address")
	clientID := flag.String("client-id", "", "client unique identifier (required)")
	logLevel := flag.String("log-level", "info", "log level: debug, info, warn, error")

	var tunnels tunnelFlags
	flag.Var(&tunnels, "tunnel", "tunnel config: tunnel_id=target_addr (e.g. -tunnel web=localhost:8080)")
	flag.Parse()

	if *clientID == "" {
		fmt.Fprintln(os.Stderr, "error: -client-id is required")
		flag.Usage()
		os.Exit(1)
	}

	if len(tunnels) == 0 {
		fmt.Fprintln(os.Stderr, "error: at least one -tunnel is required")
		flag.Usage()
		os.Exit(1)
	}

	var level slog.Level
	switch *logLevel {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: level}))
	slog.SetDefault(logger)

	var tunnelConfigs []*client.TunnelConfig
	for _, t := range tunnels {
		parts := strings.SplitN(t, "=", 2)
		if len(parts) != 2 {
			fmt.Fprintf(os.Stderr, "error: invalid tunnel format %q, expected tunnel_id=target_addr\n", t)
			os.Exit(1)
		}
		tunnelConfigs = append(tunnelConfigs, &client.TunnelConfig{
			TunnelID:   parts[0],
			TargetAddr: parts[1],
			Protocol:   protocol.ProtocolHTTP,
		})
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		logger.Info("shutdown signal received")
		cancel()
	}()

	c := client.NewClient(*serverAddr, *clientID, tunnelConfigs, logger)
	if err := c.Run(ctx); err != nil && err != context.Canceled {
		logger.Error("client error", "error", err)
		os.Exit(1)
	}
	logger.Info("client shutdown complete")
}
