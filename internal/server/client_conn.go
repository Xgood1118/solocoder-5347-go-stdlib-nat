package server

import (
	"bufio"
	"encoding/json"
	"log/slog"
	"net"
	"sync"

	"nat-traversal/internal/protocol"
)

type ClientConn struct {
	ClientID  string
	conn      net.Conn
	outbound  chan []byte
	pending   map[string]chan *protocol.HTTPResponsePayload
	pendingMu sync.Mutex
	logger    *slog.Logger
	closeOnce sync.Once
	closed    chan struct{}
}

func NewClientConn(clientID string, conn net.Conn, logger *slog.Logger) *ClientConn {
	return &ClientConn{
		ClientID: clientID,
		conn:     conn,
		outbound: make(chan []byte, 1024),
		pending:  make(map[string]chan *protocol.HTTPResponsePayload),
		logger:   logger.With("client_id", clientID),
		closed:   make(chan struct{}),
	}
}

func (cc *ClientConn) Send(msg *protocol.Message) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	select {
	case cc.outbound <- data:
		return nil
	case <-cc.closed:
		return net.ErrClosed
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
			handler(&msg)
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
