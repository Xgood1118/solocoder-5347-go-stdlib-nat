package server

import (
	"encoding/json"
	"log/slog"
	"time"

	"nat-traversal/internal/protocol"
)

type MessageHandler struct {
	tm     *TunnelManager
	stats  *Stats
	logger *slog.Logger
}

func NewMessageHandler(tm *TunnelManager, stats *Stats, logger *slog.Logger) *MessageHandler {
	return &MessageHandler{
		tm:     tm,
		stats:  stats,
		logger: logger,
	}
}

func (h *MessageHandler) Handle(cc *ClientConn, msg *protocol.Message) {
	switch msg.Type {
	case protocol.MsgTypeRegister:
		h.handleRegister(cc, msg)
	case protocol.MsgTypeHeartbeat:
		h.handleHeartbeat(cc, msg)
	case protocol.MsgTypeHTTPResponse:
		h.handleHTTPResponse(cc, msg)
	case protocol.MsgTypeTunnelClose:
		h.handleTunnelClose(cc, msg)
	default:
		h.logger.Warn("unknown message type", "type", msg.Type)
	}
}

func (h *MessageHandler) handleRegister(cc *ClientConn, msg *protocol.Message) {
	var payload protocol.RegisterPayload
	if err := json.Unmarshal(msg.Payload, &payload); err != nil {
		h.logger.Error("unmarshal register payload error", "error", err)
		return
	}

	logger := h.logger.With("client_id", payload.ClientID, "tunnel_id", payload.TunnelID)
	logger.Info("register tunnel request")

	if cc.ClientID() == "" {
		cc.SetClientID(payload.ClientID)
	}

	tunnel := h.tm.RegisterTunnel(payload.ClientID, payload.TunnelID, payload.TargetAddr, payload.Protocol, cc)

	ackPayload := protocol.RegisterAckPayload{
		TunnelID: tunnel.ID,
		Success:  true,
	}
	ackData, _ := json.Marshal(ackPayload)
	ackMsg := &protocol.Message{
		Type:      protocol.MsgTypeRegisterAck,
		RequestID: msg.RequestID,
		Payload:   ackData,
	}
	if err := cc.Send(ackMsg); err != nil {
		logger.Error("send register ack error", "error", err)
	}

	logger.Info("tunnel registered", "target_addr", tunnel.TargetAddr, "protocol", tunnel.Protocol)
	h.stats.IncTunnels()
}

func (h *MessageHandler) handleHeartbeat(cc *ClientConn, msg *protocol.Message) {
	var payload protocol.HeartbeatPayload
	if err := json.Unmarshal(msg.Payload, &payload); err != nil {
		h.logger.Error("unmarshal heartbeat payload error", "error", err)
		return
	}

	h.tm.UpdateHeartbeat(payload.ClientID)

	pongPayload := protocol.PongPayload{Timestamp: time.Now().Unix()}
	pongData, _ := json.Marshal(pongPayload)
	pongMsg := &protocol.Message{
		Type:    protocol.MsgTypePong,
		Payload: pongData,
	}
	_ = cc.Send(pongMsg)
}

func (h *MessageHandler) handleHTTPResponse(cc *ClientConn, msg *protocol.Message) {
	var payload protocol.HTTPResponsePayload
	if err := json.Unmarshal(msg.Payload, &payload); err != nil {
		h.logger.Error("unmarshal http response payload error", "error", err)
		return
	}

	logger := h.logger.With("request_id", msg.RequestID, "tunnel_id", payload.TunnelID)
	logger.Debug("received http response", "status", payload.Status)

	resolved := cc.ResolvePending(msg.RequestID, &payload)
	if !resolved {
		logger.Warn("pending request not found, maybe timeout")
	}
}

func (h *MessageHandler) handleTunnelClose(cc *ClientConn, msg *protocol.Message) {
	var payload protocol.TunnelClosePayload
	if err := json.Unmarshal(msg.Payload, &payload); err != nil {
		h.logger.Error("unmarshal tunnel close payload error", "error", err)
		return
	}

	h.logger.Info("tunnel close request", "client_id", payload.ClientID, "tunnel_id", payload.TunnelID)
	h.tm.SetClientOffline(payload.ClientID)
	h.stats.DecTunnels()
}
