package main

import (
	"encoding/csv"
	"fmt"
	"os"
	"strconv"
	"strings"
)

func loadInventory(path string) ([]GPU, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	reader := csv.NewReader(file)
	reader.Comment = '#'
	reader.FieldsPerRecord = 4

	records, err := reader.ReadAll()
	if err != nil {
		return nil, fmt.Errorf("读取 GPU 快照: %w", err)
	}
	if len(records) == 0 {
		return nil, fmt.Errorf("GPU 快照为空")
	}

	gpus := make([]GPU, 0, len(records))
	seen := make(map[string]bool)
	for _, row := range records {
		id := strings.TrimSpace(row[0])
		freeMiB, err := strconv.Atoi(strings.TrimSpace(row[3]))
		if err != nil || freeMiB < 0 {
			return nil, fmt.Errorf("GPU %q 的剩余显存无效: %q", id, row[3])
		}
		if id == "" || seen[id] {
			return nil, fmt.Errorf("GPU UUID 为空或重复: %q", id)
		}
		seen[id] = true
		gpus = append(gpus, GPU{
			id:       id,
			pciBusID: strings.TrimSpace(row[1]),
			model:    strings.TrimSpace(row[2]),
			freeMiB:  freeMiB,
		})
	}
	return gpus, nil
}
