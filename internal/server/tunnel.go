package server

import (
	"sync"
	"sync/atomic"
	"time"

	"nat-traversal/internal/protocol"
)

type TunnelManager struct {
	tunnels   map[string]*protocol.Tunnel
	byClient  map[string]map[string]*protocol.Tunnel
	mu        sync.RWMutex
	connMap   map[string]*ClientConn
	connMu    sync.RWMutex
}

func NewTunnelManager() *TunnelManager {
	return &TunnelManager{
		tunnels:  make(map[string]*protocol.Tunnel),
		byClient: make(map[string]map[string]*protocol.Tunnel),
		connMap:  make(map[string]*ClientConn),
	}
}

func (tm *TunnelManager) RegisterTunnel(clientID, tunnelID, targetAddr string, proto protocol.Protocol, conn *ClientConn) *protocol.Tunnel {
	tm.mu.Lock()
	defer tm.mu.Unlock()

	if tunnelID == "" {
		tunnelID = clientID + "-" + generateTunnelID()
	}

	t, exists := tm.tunnels[tunnelID]
	if !exists {
		t = &protocol.Tunnel{
			ID:            tunnelID,
			ClientID:      clientID,
			TargetAddr:    targetAddr,
			Protocol:      proto,
			CreatedAt:     time.Now(),
			LastHeartbeat: time.Now(),
			Status:        protocol.TunnelStatusOnline,
		}
		tm.tunnels[tunnelID] = t
	} else {
		t.TargetAddr = targetAddr
		t.Protocol = proto
		t.Status = protocol.TunnelStatusOnline
		t.LastHeartbeat = time.Now()
	}

	if _, ok := tm.byClient[clientID]; !ok {
		tm.byClient[clientID] = make(map[string]*protocol.Tunnel)
	}
	tm.byClient[clientID][tunnelID] = t

	tm.connMu.Lock()
	tm.connMap[clientID] = conn
	tm.connMu.Unlock()

	return t
}

func (tm *TunnelManager) GetTunnel(tunnelID string) (*protocol.Tunnel, bool) {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	t, ok := tm.tunnels[tunnelID]
	return t, ok
}

func (tm *TunnelManager) GetTunnelsByClient(clientID string) []*protocol.Tunnel {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	clientTunnels, ok := tm.byClient[clientID]
	if !ok {
		return nil
	}
	result := make([]*protocol.Tunnel, 0, len(clientTunnels))
	for _, t := range clientTunnels {
		result = append(result, t)
	}
	return result
}

func (tm *TunnelManager) GetAllTunnels() []*protocol.Tunnel {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	result := make([]*protocol.Tunnel, 0, len(tm.tunnels))
	for _, t := range tm.tunnels {
		result = append(result, t)
	}
	return result
}

func (tm *TunnelManager) UpdateHeartbeat(clientID string) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	clientTunnels, ok := tm.byClient[clientID]
	if !ok {
		return
	}
	now := time.Now()
	for _, t := range clientTunnels {
		t.LastHeartbeat = now
		t.Status = protocol.TunnelStatusOnline
	}
}

func (tm *TunnelManager) SetClientOffline(clientID string) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	clientTunnels, ok := tm.byClient[clientID]
	if !ok {
		return
	}
	for _, t := range clientTunnels {
		t.Status = protocol.TunnelStatusOffline
	}
}

func (tm *TunnelManager) AddTraffic(tunnelID string, upload, download int64) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	t, ok := tm.tunnels[tunnelID]
	if !ok {
		return
	}
	atomic.AddInt64(&t.UploadBytes, upload)
	atomic.AddInt64(&t.DownloadBytes, download)
}

func (tm *TunnelManager) GetClientConn(clientID string) (*ClientConn, bool) {
	tm.connMu.RLock()
	defer tm.connMu.RUnlock()
	conn, ok := tm.connMap[clientID]
	return conn, ok
}

func (tm *TunnelManager) RemoveClient(clientID string) {
	tm.mu.Lock()
	clientTunnels, ok := tm.byClient[clientID]
	if ok {
		for tid := range clientTunnels {
			delete(tm.tunnels, tid)
		}
		delete(tm.byClient, clientID)
	}
	tm.mu.Unlock()

	tm.connMu.Lock()
	delete(tm.connMap, clientID)
	tm.connMu.Unlock()
}

func (tm *TunnelManager) CheckHeartbeats(timeout time.Duration) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	now := time.Now()
	for _, t := range tm.tunnels {
		if now.Sub(t.LastHeartbeat) > timeout {
			t.Status = protocol.TunnelStatusOffline
		}
	}
}

func generateTunnelID() string {
	return time.Now().Format("20060102150405")
}
