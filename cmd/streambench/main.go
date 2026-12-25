package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

const requestBody = `{
	"model": "qwen25-lab-v3",
	"messages": [{"role": "user", "content": "用三句话解释 GPU 的作用。"}],
	"stream": true,
	"temperature": 0,
	"max_tokens": 64
}`

type measurement struct {
	status    int
	firstText time.Duration
	total     time.Duration
	err       error
}

type streamChunk struct {
	Choices []struct {
		Delta struct {
			Content string
		}
	}
}

func main() {
	port := flag.Int("port", 8080, "local gateway port")
	model := flag.String("model", "qwen25-lab-v3", "target model UID")
	rounds := flag.Int("rounds", 3, "number of benchmark rounds")
	concurrencyList := flag.String("concurrency", "1,2", "comma-separated concurrency levels, e.g. 1,2,4")
	maxTokens := flag.Int("max-tokens", 64, "max output tokens per request")
	flag.Parse()
	if *port < 1 || *port > 65535 {
		log.Fatal("port must be between 1 and 65535")
	}
	concurrencies, err := parseConcurrencies(*concurrencyList)
	if err != nil {
		log.Fatal(err)
	}
	bodyBytes, err := json.Marshal(map[string]any{
		"model":       *model,
		"messages":    []map[string]string{{"role": "user", "content": "用三句话解释 GPU 的作用。"}},
		"stream":      true,
		"temperature": 0,
		"max_tokens":  *maxTokens,
	})
	if err != nil {
		log.Fatal(err)
	}
	gatewayURL := fmt.Sprintf("http://127.0.0.1:%d/v1/chat/completions", *port)

	key := strings.TrimSpace(os.Getenv("HETERO_BENCH_API_KEY"))
	if key == "" {
		log.Fatal("set HETERO_BENCH_API_KEY to the experiment instance API key")
	}

	client := &http.Client{
		Timeout: 120 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	defer client.CloseIdleConnections()

	for round := 1; round <= *rounds; round++ {
		for _, concurrency := range concurrencies {
			results, elapsed := measureBatchWithBody(client, gatewayURL, key, concurrency, string(bodyBytes))
			fmt.Printf("round=%d concurrency=%d batch_wall_ms=%d\n", round, concurrency, elapsed.Milliseconds())
			for index, result := range results {
				if result.err != nil {
					log.Fatalf("request=%d status=%d elapsed_ms=%d error=%v",
						index+1, result.status, result.total.Milliseconds(), result.err)
				}
				fmt.Printf("  request=%d status=%d first_text_ms=%d total_ms=%d\n",
					index+1, result.status, result.firstText.Milliseconds(), result.total.Milliseconds())
			}
		}
	}
}

func parseConcurrencies(raw string) ([]int, error) {
	parts := strings.Split(raw, ",")
	out := make([]int, 0, len(parts))
	for _, p := range parts {
		v, err := strconv.Atoi(strings.TrimSpace(p))
		if err != nil || v <= 0 {
			return nil, fmt.Errorf("invalid concurrency value %q", p)
		}
		out = append(out, v)
	}
	if len(out) == 0 {
		return nil, errors.New("concurrency list is empty")
	}
	return out, nil
}

func measureBatch(client *http.Client, endpoint, key string, concurrency int) ([]measurement, time.Duration) {
	return measureBatchWithBody(client, endpoint, key, concurrency, requestBody)
}

func measureBatchWithBody(client *http.Client, endpoint, key string, concurrency int, body string) ([]measurement, time.Duration) {
	start := make(chan struct{})
	completed := make(chan struct{}, concurrency)
	results := make([]measurement, concurrency)
	for index := range results {
		go func() {
			<-start
			results[index] = measureStreamWithBody(client, endpoint, key, body)
			completed <- struct{}{}
		}()
	}

	batchStart := time.Now()
	close(start)
	for range results {
		<-completed
	}
	return results, time.Since(batchStart)
}

func measureStream(client *http.Client, endpoint, key string) measurement {
	return measureStreamWithBody(client, endpoint, key, requestBody)
}

func measureStreamWithBody(client *http.Client, endpoint, key, body string) (result measurement) {
	request, err := http.NewRequest(http.MethodPost, endpoint, bytes.NewBufferString(body))
	if err != nil {
		result.err = err
		return result
	}
	request.Header.Set("Authorization", "Bearer "+key)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "text/event-stream")

	start := time.Now()
	defer func() {
		if result.total == 0 {
			result.total = time.Since(start)
		}
	}()
	response, err := client.Do(request)
	if err != nil {
		result.err = err
		return result
	}
	defer response.Body.Close()

	result.status = response.StatusCode
	if result.status != http.StatusOK {
		result.err = fmt.Errorf("gateway returned %s", response.Status)
		return result
	}

	scanner := bufio.NewScanner(response.Body)
	for scanner.Scan() {
		payload, ok := strings.CutPrefix(scanner.Text(), "data:")
		if !ok {
			continue
		}
		elapsed := time.Since(start)
		payload = strings.TrimSpace(payload)
		if payload == "[DONE]" {
			result.total = elapsed
			if result.firstText == 0 {
				result.err = errors.New("stream finished without a text fragment")
			}
			return result
		}

		var chunk streamChunk
		if err := json.Unmarshal([]byte(payload), &chunk); err != nil {
			result.err = fmt.Errorf("decode stream chunk: %w", err)
			return result
		}
		if result.firstText == 0 && len(chunk.Choices) > 0 && chunk.Choices[0].Delta.Content != "" {
			result.firstText = elapsed
		}
	}

	result.err = scanner.Err()
	if result.err == nil {
		result.err = errors.New("stream ended before [DONE]")
	}
	return result
}
