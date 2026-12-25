package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type ModelLaunchSpec struct {
	ModelUID            string  `json:"model_uid"`
	ModelName           string  `json:"model_name"`
	ModelEngine         string  `json:"model_engine,omitempty"`
	ModelFormat         string `json:"model_format,omitempty"`
	ModelSizeInBillions string `json:"model_size_in_billions,omitempty"`
	Quantization        string `json:"quantization,omitempty"`
	GPUIdx              []int   `json:"gpu_idx,omitempty"`
}

// Executor 抽象真机模型执行器，方便单元测试用假执行器、真机接 Xinference API。
type Executor interface {
	Launch(ctx context.Context, spec ModelLaunchSpec) (string, error)
	Terminate(ctx context.Context, modelUID string) error
	Exists(ctx context.Context, modelUID string) (bool, error)
}

type XinferenceExecutor struct {
	baseURL string
	apiKey  string
	client  *http.Client
}

func NewXinferenceExecutor(baseURL, apiKey string, timeout time.Duration) *XinferenceExecutor {
	return &XinferenceExecutor{
		baseURL: strings.TrimRight(baseURL, "/"),
		apiKey:  strings.TrimSpace(apiKey),
		client:  &http.Client{Timeout: timeout},
	}
}

func (e *XinferenceExecutor) Launch(ctx context.Context, spec ModelLaunchSpec) (string, error) {
	bodyBytes, err := json.Marshal(spec)
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.baseURL+"/v1/models", bytes.NewReader(bodyBytes))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	if e.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+e.apiKey)
	}

	resp, err := e.client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("xinference launch HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}

	var parsed struct {
		ModelUID string `json:"model_uid"`
	}
	if err := json.Unmarshal(respBody, &parsed); err == nil && parsed.ModelUID != "" {
		return parsed.ModelUID, nil
	}
	return spec.ModelUID, nil
}

func (e *XinferenceExecutor) Terminate(ctx context.Context, modelUID string) error {
	endpoint := e.baseURL + "/v1/models/" + url.PathEscape(modelUID)
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, endpoint, nil)
	if err != nil {
		return err
	}
	if e.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+e.apiKey)
	}

	resp, err := e.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	// 404 说明实例已经不在了，按幂等停止视为成功
	if resp.StatusCode == http.StatusNotFound || (resp.StatusCode >= 200 && resp.StatusCode < 300) {
		return nil
	}
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	return fmt.Errorf("xinference terminate HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
}

func (e *XinferenceExecutor) Exists(ctx context.Context, modelUID string) (bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, e.baseURL+"/v1/models", nil)
	if err != nil {
		return false, err
	}
	if e.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+e.apiKey)
	}

	resp, err := e.client.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()

	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 65536))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return false, fmt.Errorf("xinference list HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}

	var parsed struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(respBody, &parsed); err != nil {
		return false, fmt.Errorf("decode /v1/models: %w", err)
	}
	for _, item := range parsed.Data {
		if item.ID == modelUID {
			return true, nil
		}
	}
	return false, nil
}
