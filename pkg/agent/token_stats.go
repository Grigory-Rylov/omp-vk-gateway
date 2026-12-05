package agent

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
)

// tokenUsage mirrors the usage object written by oh-my-pi for one request.
type tokenUsage struct {
	Input      int64 `json:"input"`
	Output     int64 `json:"output"`
	CacheRead  int64 `json:"cacheRead"`
	CacheWrite int64 `json:"cacheWrite"`
}

// sessionTokenStats is the cumulative usage of one oh-my-pi session file.
type sessionTokenStats struct {
	Input      int64
	Output     int64
	CacheRead  int64
	CacheWrite int64
	Requests   int64
}

func (s *sessionTokenStats) add(u tokenUsage) {
	s.Input += u.Input
	s.Output += u.Output
	s.CacheRead += u.CacheRead
	s.CacheWrite += u.CacheWrite
	s.Requests++
}

// sessionLogRecord is the subset of a session JSONL line needed for usage
// accounting. Assistant messages carry their request usage in message.usage;
// side-channel calls (title, job-caption, ...) are model_usage records with a
// top-level usage.
type sessionLogRecord struct {
	Type    string `json:"type"`
	Message *struct {
		Role  string      `json:"role"`
		Usage *tokenUsage `json:"usage"`
	} `json:"message"`
	Usage *tokenUsage `json:"usage"`
}

// readSessionTokenStats streams one session file and sums every completed
// assistant request plus side-channel model_usage record. A partially written
// last line (the agent may still be appending) is ignored; other I/O errors
// are returned.
func readSessionTokenStats(path string) (sessionTokenStats, error) {
	var stats sessionTokenStats
	f, err := os.Open(path)
	if err != nil {
		return stats, err
	}
	defer f.Close()

	r := bufio.NewReaderSize(f, 1<<20)
	for {
		line, err := r.ReadBytes('\n')
		if len(line) > 0 {
			var rec sessionLogRecord
			if json.Unmarshal(line, &rec) == nil {
				switch rec.Type {
				case "message":
					if rec.Message != nil && rec.Message.Role == "assistant" && rec.Message.Usage != nil {
						stats.add(*rec.Message.Usage)
					}
				case "model_usage":
					if rec.Usage != nil {
						stats.add(*rec.Usage)
					}
				}
			}
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return stats, err
		}
	}
	return stats, nil
}

// formatSessionTokenStats renders the /status token line. "Кеш" is the total
// cached prompt traffic (read + write); the parenthetical split is shown only
// when the provider actually wrote cache entries.
func formatSessionTokenStats(s sessionTokenStats) string {
	cached := s.CacheRead + s.CacheWrite
	line := fmt.Sprintf("Токены сессии: входящие %d · исходящие %d · кеш %d", s.Input, s.Output, cached)
	if s.CacheWrite > 0 {
		line += fmt.Sprintf(" (чтение %d, запись %d)", s.CacheRead, s.CacheWrite)
	}
	return line
}
