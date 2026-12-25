package main

import (
	"bytes"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestGatewayForwardsResponseAndLogsStatus(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/chat/completions" {
			t.Errorf("unexpected upstream request: %s %s", r.Method, r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer test-key" {
			t.Error("authorization was not forwarded")
		}
		body, err := io.ReadAll(r.Body)
		if err != nil || string(body) != `{"model":"test-model"}` {
			t.Errorf("unexpected upstream body: %q, error: %v", body, err)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"choices":[{"message":{"content":"你好"}}]}`)
	}))
	defer upstream.Close()

	target, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	gateway := newGateway(target, time.Second, log.New(&logs, "", 0))
	request := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"test-model"}`))
	request.Header.Set("Authorization", "Bearer test-key")
	response := httptest.NewRecorder()
	gateway.ServeHTTP(response, request)

	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), "你好") {
		t.Fatalf("unexpected response: HTTP %d %s", response.Code, response.Body.String())
	}
	if !strings.Contains(logs.String(), "status=200 duration=") {
		t.Fatalf("missing request status and duration in logs: %s", logs.String())
	}
}

func TestGatewayReturns504WhenUpstreamDoesNotSendHeaders(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case <-r.Context().Done():
		case <-time.After(time.Second):
		}
	}))
	defer upstream.Close()

	target, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	gateway := newGateway(target, 50*time.Millisecond, log.New(&logs, "", 0))
	request := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader("{}"))
	response := httptest.NewRecorder()
	gateway.ServeHTTP(response, request)

	if response.Code != http.StatusGatewayTimeout || !strings.Contains(response.Body.String(), "Gateway Timeout") {
		t.Fatalf("unexpected response: HTTP %d %s", response.Code, response.Body.String())
	}
	if !strings.Contains(logs.String(), "status=504 duration=") {
		t.Fatalf("missing timeout status and duration in logs: %s", logs.String())
	}
}

func TestGatewayPropagatesRequestIDAndTracksSSEComplete(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Request-ID") != "req-complete-1" {
			t.Errorf("upstream missing forwarded X-Request-ID: %q", r.Header.Get("X-Request-ID"))
		}
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\ndata: [DONE]\n\n")
	}))
	defer upstream.Close()

	target, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	gateway := newGateway(target, time.Second, log.New(&logs, "", 0))
	request := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader("{}"))
	request.Header.Set("X-Request-ID", "req-complete-1")
	response := httptest.NewRecorder()
	gateway.ServeHTTP(response, request)

	if response.Code != http.StatusOK || response.Header().Get("X-Request-ID") != "req-complete-1" {
		t.Fatalf("unexpected response: HTTP %d id=%q", response.Code, response.Header().Get("X-Request-ID"))
	}
	logLine := logs.String()
	if !strings.Contains(logLine, "request_id=req-complete-1") || !strings.Contains(logLine, "stream=complete") {
		t.Fatalf("expected request_id and stream=complete in logs, got: %s", logLine)
	}
}

func TestGatewayLogsIncompleteSSEStreamWhenMissingDone(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\n")
	}))
	defer upstream.Close()

	target, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	gateway := newGateway(target, time.Second, log.New(&logs, "", 0))
	request := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader("{}"))
	response := httptest.NewRecorder()
	gateway.ServeHTTP(response, request)

	requestID := response.Header().Get("X-Request-ID")
	if response.Code != http.StatusOK || requestID == "" {
		t.Fatalf("expected HTTP 200 with generated X-Request-ID, got HTTP %d id=%q", response.Code, requestID)
	}
	logLine := logs.String()
	if !strings.Contains(logLine, "request_id="+requestID) || !strings.Contains(logLine, "stream=incomplete") {
		t.Fatalf("expected generated request_id and stream=incomplete in logs, got: %s", logLine)
	}
}

func TestGatewayMetricsDistinguishOutcomes(t *testing.T) {
	mode := "complete"
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch mode {
		case "complete":
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\ndata: [DONE]\n\n")
		case "incomplete":
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"half\"}}]}\n\n")
		case "timeout":
			select {
			case <-r.Context().Done():
			case <-time.After(time.Second):
			}
		}
	}))
	defer upstream.Close()

	target, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	gateway := newGateway(target, 50*time.Millisecond, log.New(io.Discard, "", 0))

	for _, nextMode := range []string{"complete", "incomplete", "timeout"} {
		mode = nextMode
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader("{}"))
		gateway.ServeHTTP(httptest.NewRecorder(), req)
	}

	metricsResp := httptest.NewRecorder()
	gateway.ServeHTTP(metricsResp, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := metricsResp.Body.String()
	for _, want := range []string{
		`hetero_gateway_requests_total{outcome="complete"} 1`,
		`hetero_gateway_requests_total{outcome="stream_incomplete"} 1`,
		`hetero_gateway_requests_total{outcome="timeout"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("expected %q in /metrics output, got:\n%s", want, body)
		}
	}
}

func TestGatewayMetricsCountsCompleteSSEEvenIfClientClosesAfterDone(t *testing.T) {
	m := &gatewayMetrics{}
	m.record(http.StatusOK, "complete", true)
	if m.complete.Load() != 1 || m.clientCanceled.Load() != 0 {
		t.Fatalf("expected complete=1 client_canceled=0, got complete=%d canceled=%d",
			m.complete.Load(), m.clientCanceled.Load())
	}
}
