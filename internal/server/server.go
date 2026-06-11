package server

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"time"

	"nat-traversal/internal/protocol"
)

type Server struct {
	controlAddr string
	httpAddr    string
	tm          *TunnelManager
	stats       *Stats
	handler     *MessageHandler
	logger      *slog.Logger
}

func NewServer(controlAddr, httpAddr string, logger *slog.Logger) *Server {
	tm := NewTunnelManager()
	stats := NewStats()
	return &Server{
		controlAddr: controlAddr,
		httpAddr:    httpAddr,
		tm:          tm,
		stats:       stats,
		handler:     NewMessageHandler(tm, stats, logger),
		logger:      logger,
	}
}

func (s *Server) Run(ctx context.Context) error {
	errCh := make(chan error, 4)

	go func() {
		errCh <- s.runControlListener(ctx)
	}()

	go func() {
		errCh <- s.runHTTPServer(ctx)
	}()

	go s.startHeartbeatChecker(ctx)

	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-errCh:
		return err
	}
}

func (s *Server) runControlListener(ctx context.Context) error {
	ln, err := net.Listen("tcp", s.controlAddr)
	if err != nil {
		return err
	}
	s.logger.Info("control server listening", "addr", s.controlAddr)

	go func() {
		<-ctx.Done()
		ln.Close()
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-ctx.Done():
				return nil
			default:
				s.logger.Error("accept error", "error", err)
				continue
			}
		}
		go s.handleClientConn(conn)
	}
}

func (s *Server) handleClientConn(conn net.Conn) {
	logger := s.logger.With("remote_addr", conn.RemoteAddr().String())
	logger.Info("client connected")

	cc := NewClientConn("", conn, logger)
	cc.StartWriter()
	cc.StartReader(func(msg *protocol.Message) {
		s.handler.Handle(cc, msg)
	})

	go func() {
		<-cc.closed
		cid := cc.ClientID()
		logger.Info("client disconnected", "client_id", cid)
		if cid != "" {
			s.tm.SetClientOffline(cid)
		}
	}()
}

func (s *Server) runHTTPServer(ctx context.Context) error {
	httpHandler := NewHTTPHandler(s.tm, s.stats, s.logger)
	srv := &http.Server{
		Addr:         s.httpAddr,
		Handler:      httpHandler,
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 90 * time.Second,
		IdleTimeout:  120 * time.Second,
	}
	s.logger.Info("http server listening", "addr", s.httpAddr)

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		srv.Shutdown(shutdownCtx)
	}()

	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}

func (s *Server) startHeartbeatChecker(ctx context.Context) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.tm.CheckHeartbeats(90 * time.Second)
		}
	}
}
