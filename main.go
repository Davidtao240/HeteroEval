package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

const defaultGatewayTimeout = 15 * time.Second

func main() {
	listenAddr := os.Getenv("GATEWAY_LISTEN_ADDR")
	if listenAddr == "" {
		listenAddr = "127.0.0.1:8080"
	}
	upstreamURL := os.Getenv("GATEWAY_UPSTREAM_URL")
	if upstreamURL == "" {
		upstreamURL = "http://127.0.0.1:19010"
	}
	upstream, err := url.Parse(upstreamURL)
	if err != nil || upstream.Hostname() == "" || (upstream.Scheme != "http" && upstream.Scheme != "https") {
		log.Fatal("GATEWAY_UPSTREAM_URL must be an absolute HTTP or HTTPS URL")
	}

	headerTimeout := defaultGatewayTimeout
	if value := strings.TrimSpace(os.Getenv("GATEWAY_HEADER_TIMEOUT_SEC")); value != "" {
		seconds, err := strconv.ParseInt(value, 10, 64)
		const maxSeconds = (1<<63 - 1) / int64(time.Second)
		if err != nil || seconds <= 0 || seconds > maxSeconds {
			log.Fatal("GATEWAY_HEADER_TIMEOUT_SEC must be a positive integer number of seconds that fits in a time.Duration")
		}
		headerTimeout = time.Duration(seconds) * time.Second
	}
	gateway := newGateway(upstream, headerTimeout, log.Default())
	version := os.Getenv("GATEWAY_VERSION")
	server := &http.Server{
		Addr: listenAddr,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if version != "" {
				w.Header().Set("X-Gateway-Version", version)
			}
			gateway.ServeHTTP(w, r)
		}),
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	serverError := make(chan error, 1)
	go func() {
		log.Printf("gateway listening on %s", listenAddr)
		serverError <- server.ListenAndServe()
	}()

	select {
	case err := <-serverError:
		log.Fatal(err)
	case <-ctx.Done():
		stop()
	}

	log.Println("gateway shutdown started; waiting for active requests")
	shutdownContext, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownContext); err != nil {
		_ = server.Close()
		log.Fatalf("gateway shutdown: %v", err)
	}
	log.Println("gateway shutdown complete")
}

func newGateway(upstream *url.URL, headerTimeout time.Duration, logger *log.Logger) http.Handler {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DialContext = (&net.Dialer{Timeout: defaultGatewayTimeout, KeepAlive: 30 * time.Second}).DialContext
	transport.ResponseHeaderTimeout = headerTimeout

	proxy := httputil.NewSingleHostReverseProxy(upstream)
	proxy.Transport = transport
	proxy.ErrorHandler = writeUpstreamError

	metrics := &gatewayMetrics{}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		metrics.writePrometheus(w)
	})
	mux.Handle("POST /v1/chat/completions", proxy)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		requestID := resolveRequestID(r)
		r.Header.Set("X-Request-ID", requestID)
		w.Header().Set("X-Request-ID", requestID)

		response := &loggedResponse{ResponseWriter: w}
		defer func() {
			canceled := r.Context().Err() != nil
			stream := response.streamStatus()
			if r.URL.Path == "/v1/chat/completions" {
				metrics.record(response.status, stream, canceled)
			}
			logger.Printf("request_id=%s method=%s path=%q status=%d duration=%s stream=%s client_canceled=%t",
				requestID, r.Method, r.URL.Path, response.status, time.Since(start), stream, canceled)
		}()
		mux.ServeHTTP(response, r)
	})
}

func writeUpstreamError(w http.ResponseWriter, r *http.Request, err error) {
	if r.Context().Err() != nil {
		return
	}

	status := http.StatusBadGateway
	var networkError net.Error
	if errors.As(err, &networkError) && networkError.Timeout() {
		status = http.StatusGatewayTimeout
	}

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": http.StatusText(status)})
}

type loggedResponse struct {
	http.ResponseWriter
	status     int
	isSSE      bool
	sseDone    bool
	sseLineBuf string
}

func (w *loggedResponse) WriteHeader(status int) {
	if w.status == 0 && status >= 200 {
		w.status = status
	}
	if strings.Contains(strings.ToLower(w.Header().Get("Content-Type")), "text/event-stream") {
		w.isSSE = true
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *loggedResponse) Write(body []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	if !w.isSSE && strings.Contains(strings.ToLower(w.Header().Get("Content-Type")), "text/event-stream") {
		w.isSSE = true
	}
	if w.isSSE && !w.sseDone {
		w.observeSSE(body)
	}
	return w.ResponseWriter.Write(body)
}

func (w *loggedResponse) observeSSE(chunk []byte) {
	w.sseLineBuf += string(chunk)
	for {
		idx := strings.IndexByte(w.sseLineBuf, '\n')
		if idx < 0 {
			break
		}
		line := strings.TrimSpace(w.sseLineBuf[:idx])
		w.sseLineBuf = w.sseLineBuf[idx+1:]
		if payload, ok := strings.CutPrefix(line, "data:"); ok && strings.TrimSpace(payload) == "[DONE]" {
			w.sseDone = true
			return
		}
	}
	if payload, ok := strings.CutPrefix(strings.TrimSpace(w.sseLineBuf), "data:"); ok && strings.TrimSpace(payload) == "[DONE]" {
		w.sseDone = true
	}
}

func (w *loggedResponse) streamStatus() string {
	if !w.isSSE {
		return "non_stream"
	}
	if w.sseDone {
		return "complete"
	}
	return "incomplete"
}

func (w *loggedResponse) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func resolveRequestID(r *http.Request) string {
	if id := strings.TrimSpace(r.Header.Get("X-Request-ID")); id != "" {
		return id
	}
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return fmt.Sprintf("req-%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(buf[:])
}

type gatewayMetrics struct {
	complete         atomic.Int64
	streamIncomplete atomic.Int64
	timeout          atomic.Int64
	upstreamError    atomic.Int64
	clientCanceled   atomic.Int64
}

func (m *gatewayMetrics) record(status int, stream string, canceled bool) {
	switch {
	case status >= 200 && status < 300 && stream == "complete":
		m.complete.Add(1)
	case canceled:
		m.clientCanceled.Add(1)
	case status == http.StatusGatewayTimeout:
		m.timeout.Add(1)
	case status >= 200 && status < 300 && stream == "incomplete":
		m.streamIncomplete.Add(1)
	case status >= 200 && status < 300:
		m.complete.Add(1)
	default:
		m.upstreamError.Add(1)
	}
}

func (m *gatewayMetrics) writePrometheus(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, "# HELP hetero_gateway_requests_total Total inference requests handled by the gateway grouped by outcome.\n")
	fmt.Fprintf(w, "# TYPE hetero_gateway_requests_total counter\n")
	fmt.Fprintf(w, "hetero_gateway_requests_total{outcome=\"complete\"} %d\n", m.complete.Load())
	fmt.Fprintf(w, "hetero_gateway_requests_total{outcome=\"stream_incomplete\"} %d\n", m.streamIncomplete.Load())
	fmt.Fprintf(w, "hetero_gateway_requests_total{outcome=\"timeout\"} %d\n", m.timeout.Load())
	fmt.Fprintf(w, "hetero_gateway_requests_total{outcome=\"upstream_error\"} %d\n", m.upstreamError.Load())
	fmt.Fprintf(w, "hetero_gateway_requests_total{outcome=\"client_canceled\"} %d\n", m.clientCanceled.Load())
}
