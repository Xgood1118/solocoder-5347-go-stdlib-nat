package client

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"nat-traversal/internal/protocol"
)

type TunnelConfig struct {
	TunnelID   string
	TargetAddr string
	Protocol   protocol.Protocol
}

type Client struct {
	serverAddr  string
	clientID    string
	tunnels     []*TunnelConfig
	logger      *slog.Logger
	conn        net.Conn
	outbound    chan []byte
	connMu      sync.Mutex
	closeOnce   sync.Once
	closed      chan struct{}
	httpClient  *http.Client
}

func NewClient(serverAddr, clientID string, tunnels []*TunnelConfig, logger *slog.Logger) *Client {
	return &Client{
		serverAddr: serverAddr,
		clientID:   clientID,
		tunnels:    tunnels,
		logger:     logger.With("client_id", clientID),
		outbound:   make(chan []byte, 1024),
		closed:     make(chan struct{}),
		httpClient: &http.Client{
			Timeout: 60 * time.Second,
		},
	}
}

func (c *Client) Run(ctx context.Context) error {
	backoff := 1 * time.Second
	maxBackoff := 60 * time.Second

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		c.logger.Info("connecting to server", "addr", c.serverAddr)
		err := c.connectAndServe(ctx)
		if err != nil {
			c.logger.Error("connection error", "error", err)
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}

		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

func (c *Client) connectAndServe(ctx context.Context) error {
	conn, err := net.Dial("tcp", c.serverAddr)
	if err != nil {
		return err
	}

	c.connMu.Lock()
	c.conn = conn
	c.outbound = make(chan []byte, 1024)
	c.connMu.Unlock()

	defer func() {
		c.connMu.Lock()
		if c.conn != nil {
			c.conn.Close()
			c.conn = nil
		}
		c.connMu.Unlock()
	}()

	c.logger.Info("connected to server")

	for _, t := range c.tunnels {
		if err := c.sendRegister(t); err != nil {
			c.logger.Error("send register error", "tunnel_id", t.TunnelID, "error", err)
			return err
		}
		c.logger.Info("tunnel registered", "tunnel_id", t.TunnelID, "target", t.TargetAddr)
	}

	readerDone := make(chan struct{})
	writerDone := make(chan struct{})
	heartbeatDone := make(chan struct{})

	go c.readerLoop(conn, readerDone)
	go c.writerLoop(conn, writerDone)
	go c.heartbeatLoop(ctx, heartbeatDone)

	select {
	case <-ctx.Done():
		c.sendTunnelClose()
		return ctx.Err()
	case <-readerDone:
	case <-writerDone:
	case <-heartbeatDone:
	}

	return nil
}

func (c *Client) sendRegister(t *TunnelConfig) error {
	payload := protocol.RegisterPayload{
		ClientID:   c.clientID,
		TunnelID:   t.TunnelID,
		TargetAddr: t.TargetAddr,
		Protocol:   t.Protocol,
	}
	payloadData, _ := json.Marshal(payload)
	msg := &protocol.Message{
		Type:      protocol.MsgTypeRegister,
		RequestID: uuid.New().String(),
		Payload:   payloadData,
	}
	return c.sendMessage(msg)
}

func (c *Client) sendTunnelClose() {
	for _, t := range c.tunnels {
		payload := protocol.TunnelClosePayload{
			ClientID: c.clientID,
			TunnelID: t.TunnelID,
		}
		payloadData, _ := json.Marshal(payload)
		msg := &protocol.Message{
			Type:    protocol.MsgTypeTunnelClose,
			Payload: payloadData,
		}
		_ = c.sendMessage(msg)
	}
}

func (c *Client) sendMessage(msg *protocol.Message) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	c.connMu.Lock()
	outbound := c.outbound
	c.connMu.Unlock()
	select {
	case outbound <- data:
		return nil
	case <-c.closed:
		return net.ErrClosed
	}
}

func (c *Client) readerLoop(conn net.Conn, done chan struct{}) {
	defer close(done)
	scanner := bufio.NewScanner(conn)
	scanner.Buffer(make([]byte, 0, 64*1024), 10*1024*1024)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var msg protocol.Message
		if err := json.Unmarshal(line, &msg); err != nil {
			c.logger.Error("unmarshal message error", "error", err)
			continue
		}
		go c.handleMessage(&msg)
	}
	if err := scanner.Err(); err != nil {
		c.logger.Error("read error", "error", err)
	}
}

func (c *Client) writerLoop(conn net.Conn, done chan struct{}) {
	defer close(done)
	for {
		c.connMu.Lock()
		outbound := c.outbound
		c.connMu.Unlock()
		select {
		case data, ok := <-outbound:
			if !ok {
				return
			}
			_, err := conn.Write(data)
			if err != nil {
				c.logger.Error("write error", "error", err)
				return
			}
		case <-c.closed:
			return
		}
	}
}

func (c *Client) heartbeatLoop(ctx context.Context, done chan struct{}) {
	defer close(done)
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			payload := protocol.HeartbeatPayload{ClientID: c.clientID}
			payloadData, _ := json.Marshal(payload)
			msg := &protocol.Message{
				Type:    protocol.MsgTypeHeartbeat,
				Payload: payloadData,
			}
			if err := c.sendMessage(msg); err != nil {
				c.logger.Error("send heartbeat error", "error", err)
				return
			}
		}
	}
}

func (c *Client) handleMessage(msg *protocol.Message) {
	switch msg.Type {
	case protocol.MsgTypeRegisterAck:
		c.handleRegisterAck(msg)
	case protocol.MsgTypePong:
	case protocol.MsgTypeHTTPRequest:
		c.handleHTTPRequest(msg)
	case protocol.MsgTypeError:
		c.logger.Error("received error message", "request_id", msg.RequestID)
	default:
		c.logger.Warn("unknown message type", "type", msg.Type)
	}
}

func (c *Client) handleRegisterAck(msg *protocol.Message) {
	var payload protocol.RegisterAckPayload
	if err := json.Unmarshal(msg.Payload, &payload); err != nil {
		c.logger.Error("unmarshal register ack error", "error", err)
		return
	}
	if payload.Success {
		c.logger.Info("register ack", "tunnel_id", payload.TunnelID)
	} else {
		c.logger.Error("register failed", "tunnel_id", payload.TunnelID, "error", payload.Error)
	}
}

func (c *Client) handleHTTPRequest(msg *protocol.Message) {
	var reqPayload protocol.HTTPRequestPayload
	if err := json.Unmarshal(msg.Payload, &reqPayload); err != nil {
		c.logger.Error("unmarshal http request error", "error", err)
		return
	}

	logger := c.logger.With("request_id", msg.RequestID, "tunnel_id", reqPayload.TunnelID)

	var targetAddr string
	for _, t := range c.tunnels {
		if t.TunnelID == reqPayload.TunnelID {
			targetAddr = t.TargetAddr
			break
		}
	}
	if targetAddr == "" {
		logger.Error("tunnel not found in config")
		c.sendErrorResponse(msg.RequestID, reqPayload.TunnelID, 404, "Tunnel not found")
		return
	}

	decodedBody, err := base64.StdEncoding.DecodeString(reqPayload.Body)
	if err != nil {
		logger.Error("decode body error", "error", err)
		c.sendErrorResponse(msg.RequestID, reqPayload.TunnelID, 400, "Invalid body")
		return
	}

	targetURL := "http://" + targetAddr + reqPayload.Path
	httpReq, err := http.NewRequest(reqPayload.Method, targetURL, strings.NewReader(string(decodedBody)))
	if err != nil {
		logger.Error("create http request error", "error", err)
		c.sendErrorResponse(msg.RequestID, reqPayload.TunnelID, 500, "Internal error")
		return
	}

	for _, h := range reqPayload.Headers {
		for _, v := range h.Values {
			httpReq.Header.Add(h.Key, v)
		}
	}
	httpReq.Header.Set("Host", targetAddr)

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		logger.Error("http request error", "error", err)
		c.sendErrorResponse(msg.RequestID, reqPayload.TunnelID, 502, "Bad gateway")
		return
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		logger.Error("read response body error", "error", err)
		c.sendErrorResponse(msg.RequestID, reqPayload.TunnelID, 500, "Internal error")
		return
	}

	respHeaders := make([]protocol.HTTPHeader, 0, len(resp.Header))
	for k, v := range resp.Header {
		respHeaders = append(respHeaders, protocol.HTTPHeader{Key: k, Values: v})
	}

	respPayload := protocol.HTTPResponsePayload{
		TunnelID: reqPayload.TunnelID,
		Status:   resp.StatusCode,
		Headers:  respHeaders,
		Body:     base64.StdEncoding.EncodeToString(respBody),
	}
	respPayloadData, _ := json.Marshal(respPayload)
	respMsg := &protocol.Message{
		Type:      protocol.MsgTypeHTTPResponse,
		RequestID: msg.RequestID,
		Payload:   respPayloadData,
	}

	if err := c.sendMessage(respMsg); err != nil {
		logger.Error("send http response error", "error", err)
	}

	logger.Debug("http response sent", "status", resp.StatusCode)
}

func (c *Client) sendErrorResponse(requestID, tunnelID string, status int, message string) {
	respPayload := protocol.HTTPResponsePayload{
		TunnelID: tunnelID,
		Status:   status,
		Headers: []protocol.HTTPHeader{
			{Key: "Content-Type", Values: []string{"text/plain"}},
		},
		Body: base64.StdEncoding.EncodeToString([]byte(message)),
	}
	respPayloadData, _ := json.Marshal(respPayload)
	respMsg := &protocol.Message{
		Type:      protocol.MsgTypeHTTPResponse,
		RequestID: requestID,
		Payload:   respPayloadData,
	}
	_ = c.sendMessage(respMsg)
}

func (c *Client) Close() {
	c.closeOnce.Do(func() {
		close(c.closed)
	})
}
