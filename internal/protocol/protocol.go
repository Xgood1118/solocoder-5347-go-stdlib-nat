package protocol

import (
	"encoding/json"
	"time"
)

const (
	MsgTypeRegister      = "register"
	MsgTypeRegisterAck   = "register_ack"
	MsgTypeHeartbeat     = "heartbeat"
	MsgTypePong          = "pong"
	MsgTypeHTTPRequest   = "http_request"
	MsgTypeHTTPResponse  = "http_response"
	MsgTypeTunnelClose   = "tunnel_close"
	MsgTypeError         = "error"
)

type Protocol string

const (
	ProtocolHTTP Protocol = "http"
	ProtocolTCP  Protocol = "tcp"
)

type Message struct {
	Type      string          `json:"type"`
	RequestID string          `json:"request_id,omitempty"`
	Payload   json.RawMessage `json:"payload,omitempty"`
}

type RegisterPayload struct {
	ClientID   string   `json:"client_id"`
	TunnelID   string   `json:"tunnel_id,omitempty"`
	TargetAddr string   `json:"target_addr"`
	Protocol   Protocol `json:"protocol"`
}

type RegisterAckPayload struct {
	TunnelID string `json:"tunnel_id"`
	Success  bool   `json:"success"`
	Error    string `json:"error,omitempty"`
}

type HeartbeatPayload struct {
	ClientID string `json:"client_id"`
}

type PongPayload struct {
	Timestamp int64 `json:"timestamp"`
}

type HTTPHeader struct {
	Key    string   `json:"key"`
	Values []string `json:"values"`
}

type HTTPRequestPayload struct {
	TunnelID string       `json:"tunnel_id"`
	Method   string       `json:"method"`
	Path     string       `json:"path"`
	Headers  []HTTPHeader `json:"headers"`
	Body     string       `json:"body"`
}

type HTTPResponsePayload struct {
	TunnelID string       `json:"tunnel_id"`
	Status   int          `json:"status"`
	Headers  []HTTPHeader `json:"headers"`
	Body     string       `json:"body"`
}

type TunnelClosePayload struct {
	ClientID string `json:"client_id"`
	TunnelID string `json:"tunnel_id"`
}

type ErrorPayload struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type TunnelStatus string

const (
	TunnelStatusOnline  TunnelStatus = "online"
	TunnelStatusOffline TunnelStatus = "offline"
)

type Tunnel struct {
	ID            string       `json:"id"`
	ClientID      string       `json:"client_id"`
	TargetAddr    string       `json:"target_addr"`
	Protocol      Protocol     `json:"protocol"`
	CreatedAt     time.Time    `json:"created_at"`
	LastHeartbeat time.Time    `json:"last_heartbeat"`
	UploadBytes   int64        `json:"upload_bytes"`
	DownloadBytes int64        `json:"download_bytes"`
	Status        TunnelStatus `json:"status"`
}
