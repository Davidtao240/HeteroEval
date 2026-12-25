package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestMeasureBatchOverlapsRequests(t *testing.T) {
	var arrivals atomic.Int32
	bothArrived := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Model  string
			Stream bool
		}
		err := json.NewDecoder(r.Body).Decode(&request)
		if err != nil || r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer test-key" ||
			request.Model != "qwen25-lab-v3" || !request.Stream {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if arrivals.Add(1) == 2 {
			close(bothArrived)
		}
		select {
		case <-bothArrived:
		case <-r.Context().Done():
			return
		}

		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n")
		w.(http.Flusher).Flush()
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"GPU\"}}]}\n\ndata: [DONE]\n\n")
	}))
	defer server.Close()

	client := server.Client()
	client.Timeout = 3 * time.Second
	results, batchTime := measureBatch(client, server.URL, "test-key", 2)
	for index, result := range results {
		if result.err != nil || result.status != http.StatusOK ||
			result.firstText <= 0 || result.firstText > result.total || result.total > batchTime {
			t.Errorf("request %d: %+v, batch duration %s", index+1, result, batchTime)
		}
	}
}
