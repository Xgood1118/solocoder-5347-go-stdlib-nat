package server

import (
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	"nat-traversal/internal/protocol"
)

const maxRequestBodySize = 10 << 20

type HTTPHandler struct {
	tm      *TunnelManager
	stats   *Stats
	logger  *slog.Logger
	apiUser string
	apiPass string
}

func NewHTTPHandler(tm *TunnelManager, stats *Stats, logger *slog.Logger) *HTTPHandler {
	return &HTTPHandler{
		tm:      tm,
		stats:   stats,
		logger:  logger,
		apiUser: os.Getenv("NAT_API_USER"),
		apiPass: os.Getenv("NAT_API_PASS"),
	}
}

func (h *HTTPHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path

	switch {
	case path == "/healthz":
		h.handleHealthz(w, r)
		return
	case path == "/metrics":
		h.handleMetrics(w, r)
		return
	case strings.HasPrefix(path, "/api/"):
		if !h.checkAuth(w, r) {
			return
		}
		if path == "/api/tunnels" {
			h.handleAPITunnels(w, r)
			return
		}
		http.NotFound(w, r)
		return
	default:
		h.handleProxy(w, r)
		return
	}
}

func (h *HTTPHandler) checkAuth(w http.ResponseWriter, r *http.Request) bool {
	if h.apiUser == "" && h.apiPass == "" {
		return true
	}
	user, pass, ok := r.BasicAuth()
	if !ok {
		w.Header().Set("WWW-Authenticate", `Basic realm="NAT Admin"`)
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return false
	}
	userOk := subtle.ConstantTimeCompare([]byte(user), []byte(h.apiUser)) == 1
	passOk := subtle.ConstantTimeCompare([]byte(pass), []byte(h.apiPass)) == 1
	if !userOk || !passOk {
		w.Header().Set("WWW-Authenticate", `Basic realm="NAT Admin"`)
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return false
	}
	return true
}

func (h *HTTPHandler) handleHealthz(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

func (h *HTTPHandler) handleMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	fmt.Fprintf(w, "# HELP nat_active_tunnels Number of active tunnels\n")
	fmt.Fprintf(w, "# TYPE nat_active_tunnels gauge\n")
	fmt.Fprintf(w, "nat_active_tunnels %d\n", h.stats.GetActiveTunnels())
	fmt.Fprintf(w, "# HELP nat_total_requests Total number of requests\n")
	fmt.Fprintf(w, "# TYPE nat_total_requests counter\n")
	fmt.Fprintf(w, "nat_total_requests %d\n", h.stats.GetTotalRequests())
	fmt.Fprintf(w, "# HELP nat_total_errors Total number of errors\n")
	fmt.Fprintf(w, "# TYPE nat_total_errors counter\n")
	fmt.Fprintf(w, "nat_total_errors %d\n", h.stats.GetTotalErrors())
	fmt.Fprintf(w, "# HELP nat_avg_latency_ms Average request latency in ms\n")
	fmt.Fprintf(w, "# TYPE nat_avg_latency_ms gauge\n")
	fmt.Fprintf(w, "nat_avg_latency_ms %.2f\n", h.stats.GetAvgLatencyMs())
}

func (h *HTTPHandler) handleAPITunnels(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	tunnels := h.tm.GetAllTunnels()
	json.NewEncoder(w).Encode(tunnels)
}

func (h *HTTPHandler) handleProxy(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	traceID := uuid.New().String()
	logger := h.logger.With("trace_id", traceID)

	h.stats.IncRequests()

	path := r.URL.Path
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	parts := strings.SplitN(path[1:], "/", 2)
	if len(parts) < 1 || parts[0] == "" {
		h.stats.IncErrors()
		http.Error(w, "Bad Request: missing tunnel_id", http.StatusBadRequest)
		return
	}
	tunnelID := parts[0]
	subPath := ""
	if len(parts) > 1 {
		subPath = "/" + parts[1]
	}
	if r.URL.RawQuery != "" {
		subPath += "?" + r.URL.RawQuery
	}

	logger = logger.With("tunnel_id", tunnelID, "path", subPath, "method", r.Method)

	tunnel, ok := h.tm.GetTunnel(tunnelID)
	if !ok {
		logger.Warn("tunnel not found")
		h.stats.IncErrors()
		http.Error(w, "Tunnel not found", http.StatusNotFound)
		return
	}
	if tunnel.Status != protocol.TunnelStatusOnline {
		logger.Warn("tunnel offline")
		h.stats.IncErrors()
		http.Error(w, "Tunnel offline", http.StatusBadGateway)
		return
	}

	cc, ok := h.tm.GetClientConn(tunnel.ClientID)
	if !ok || cc.IsClosed() {
		logger.Warn("client connection not available")
		h.stats.IncErrors()
		h.tm.SetClientOffline(tunnel.ClientID)
		http.Error(w, "Client disconnected", http.StatusBadGateway)
		return
	}

	limitedReader := io.LimitReader(r.Body, maxRequestBodySize)
	bodyBytes, err := io.ReadAll(limitedReader)
	r.Body.Close()
	if err != nil {
		logger.Error("read request body error", "error", err)
		h.stats.IncErrors()
		http.Error(w, "Internal server error", http.StatusInternalServerError)
		return
	}

	headers := make([]protocol.HTTPHeader, 0, len(r.Header))
	for k, v := range r.Header {
		if strings.EqualFold(k, "Connection") || strings.EqualFold(k, "Proxy-Connection") {
			continue
		}
		headers = append(headers, protocol.HTTPHeader{Key: k, Values: v})
	}

	reqPayload := protocol.HTTPRequestPayload{
		TunnelID: tunnelID,
		Method:   r.Method,
		Path:     subPath,
		Headers:  headers,
		Body:     base64.StdEncoding.EncodeToString(bodyBytes),
	}
	reqData, _ := json.Marshal(reqPayload)
	reqMsg := &protocol.Message{
		Type:      protocol.MsgTypeHTTPRequest,
		RequestID: traceID,
		Payload:   reqData,
	}

	respCh := make(chan *protocol.HTTPResponsePayload, 1)
	cc.RegisterPending(traceID, respCh)

	uploadBytes := int64(len(bodyBytes))
	h.tm.AddTraffic(tunnelID, uploadBytes, 0)

	if err := cc.Send(reqMsg); err != nil {
		logger.Error("send http request error", "error", err)
		cc.RemovePending(traceID)
		h.stats.IncErrors()
		http.Error(w, "Failed to forward request", http.StatusBadGateway)
		return
	}

	logger.Debug("http request forwarded")

	timeout := time.NewTimer(60 * time.Second)
	defer timeout.Stop()

	var respPayload *protocol.HTTPResponsePayload
	select {
	case respPayload = <-respCh:
		if respPayload == nil {
			logger.Warn("pending channel closed, client disconnected")
			h.stats.IncErrors()
			http.Error(w, "Client disconnected during request", http.StatusBadGateway)
			return
		}
	case <-timeout.C:
		logger.Warn("request timeout")
		cc.RemovePending(traceID)
		h.stats.IncErrors()
		http.Error(w, "Request timeout", http.StatusGatewayTimeout)
		return
	}

	decodedBody, err := base64.StdEncoding.DecodeString(respPayload.Body)
	if err != nil {
		logger.Error("decode response body error", "error", err)
		h.stats.IncErrors()
		http.Error(w, "Internal server error", http.StatusInternalServerError)
		return
	}

	downloadBytes := int64(len(decodedBody))
	h.tm.AddTraffic(tunnelID, 0, downloadBytes)

	for _, hdr := range respPayload.Headers {
		for _, v := range hdr.Values {
			w.Header().Add(hdr.Key, v)
		}
	}
	w.WriteHeader(respPayload.Status)
	w.Write(decodedBody)

	h.stats.RecordLatency(time.Since(start))
	logger.Debug("http response sent", "status", respPayload.Status, "latency_ms", time.Since(start).Milliseconds())
}
