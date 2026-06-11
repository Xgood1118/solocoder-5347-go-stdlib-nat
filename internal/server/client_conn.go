package server

import (
	"bufio"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"nat-traversal/internal/protocol"
)

var ErrSendTimeout = errors.New("send timeout")

type ClientConn struct {
	clientID  atomic.Value
	conn      net.Conn
	outbound  chan []byte
	pending   map[string]chan *protocol.HTTPResponsePayload
	pendingMu sync.Mutex
	logger    *slog.Logger
	closeOnce sync.Once
	closed    chan struct{}
	sendTimeout time.Duration
}

func NewClientConn(clientID string, conn net.Conn, logger *slog.Logger) *ClientConn {
	cc := &ClientConn{
		conn:        conn,
		outbound:    make(chan []byte, 1024),
		pending:     make(map[string]chan *protocol.HTTPResponsePayload),
		logger:      logger,
		closed:      make(chan struct{}),
		sendTimeout: 5 * time.Second,
	}
	cc.clientID.Store(clientID)
	if clientID != "" {
		cc.logger = logger.With("client_id", clientID)
	}
	return cc
}

func (cc *ClientConn) ClientID() string {
	v := cc.clientID.Load()
	if v == nil {
		return ""
	}
	return v.(string)
}

func (cc *ClientConn) SetClientID(id string) {
	cc.clientID.Store(id)
	cc.logger = cc.logger.With("client_id", id)
}

func (cc *ClientConn) Send(msg *protocol.Message) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	timer := time.NewTimer(cc.sendTimeout)
	defer timer.Stop()
	select {
	case cc.outbound <- data:
		return nil
	case <-cc.closed:
		return net.ErrClosed
	case <-timer.C:
		return ErrSendTimeout
	}
}

func (cc *ClientConn) RegisterPending(requestID string, ch chan *protocol.HTTPResponsePayload) {
	cc.pendingMu.Lock()
	cc.pending[requestID] = ch
	cc.pendingMu.Unlock()
}

func (cc *ClientConn) ResolvePending(requestID string, resp *protocol.HTTPResponsePayload) bool {
	cc.pendingMu.Lock()
	ch, ok := cc.pending[requestID]
	if ok {
		delete(cc.pending, requestID)
	}
	cc.pendingMu.Unlock()
	if ok {
		select {
		case ch <- resp:
		default:
		}
		return true
	}
	return false
}

func (cc *ClientConn) RemovePending(requestID string) {
	cc.pendingMu.Lock()
	delete(cc.pending, requestID)
	cc.pendingMu.Unlock()
}

func (cc *ClientConn) StartWriter() {
	go func() {
		for {
			select {
			case data := <-cc.outbound:
				_, err := cc.conn.Write(data)
				if err != nil {
					cc.logger.Error("write error", "error", err)
					cc.Close()
					return
				}
			case <-cc.closed:
				return
			}
		}
	}()
}

func (cc *ClientConn) StartReader(handler func(*protocol.Message)) {
	go func() {
		scanner := bufio.NewScanner(cc.conn)
		scanner.Buffer(make([]byte, 0, 64*1024), 10*1024*1024)
		for scanner.Scan() {
			line := scanner.Bytes()
			if len(line) == 0 {
				continue
			}
			var msg protocol.Message
			if err := json.Unmarshal(line, &msg); err != nil {
				cc.logger.Error("unmarshal message error", "error", err)
				continue
			}
			go handler(&msg)
		}
		if err := scanner.Err(); err != nil {
			cc.logger.Error("read error", "error", err)
		}
		cc.Close()
	}()
}

func (cc *ClientConn) Close() {
	cc.closeOnce.Do(func() {
		close(cc.closed)
		cc.conn.Close()

		cc.pendingMu.Lock()
		for _, ch := range cc.pending {
			close(ch)
		}
		cc.pending = nil
		cc.pendingMu.Unlock()
	})
}

func (cc *ClientConn) IsClosed() bool {
	select {
	case <-cc.closed:
		return true
	default:
		return false
	}
}
