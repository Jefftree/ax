// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package fastagent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	defaultBoardTimeout         = 2 * time.Second
	boardPollLimit              = 20
	maxBoardEntryChars          = 600
	maxBoardFooterChars         = 3000
	maxBoardRespBytes           = 1 << 20
	defaultBoardClaimTTLSeconds = 300
	liveBoardFooterHeader       = "[LIVE SWARM BOARD UPDATES]"
	oracleFileMetaKey           = "oracle_file"
	oracleSHA256MetaKey         = "oracle_sha256"
)

var validOracleFilenameRe = regexp.MustCompile(`^swarm_contract_(?:[A-Za-z0-9_-]+_)?test\.go$`)

type boardEntry struct {
	Seq      int64             `json:"seq"`
	Kind     string            `json:"kind"`
	From     string            `json:"from"`
	To       string            `json:"to,omitempty"`
	Body     string            `json:"body"`
	Metadata map[string]string `json:"metadata,omitempty"`
}

type liveOracleArtifact struct {
	Seq      int64
	Filename string
	SHA256   string
	Content  string
}

type boardClient struct {
	baseURL    string
	token      string
	workerID   string
	timeout    time.Duration
	httpClient *http.Client
}

func newBoardClient(baseURL, token, workerID string, timeout time.Duration, hc *http.Client) *boardClient {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if base == "" {
		return nil
	}
	id := strings.TrimSpace(workerID)
	if id == "" {
		id = "worker"
	}
	if timeout <= 0 {
		timeout = defaultBoardTimeout
	}
	if hc == nil {
		hc = &http.Client{}
	}
	return &boardClient{
		baseURL:    base,
		token:      strings.TrimSpace(token),
		workerID:   id,
		timeout:    timeout,
		httpClient: hc,
	}
}

func (c *boardClient) shareFinding(ctx context.Context, body, to string) (boardEntry, error) {
	body = strings.TrimSpace(body)
	if body == "" {
		return boardEntry{}, errors.New("body is required")
	}
	to = strings.TrimSpace(to)
	if to == "" {
		to = "@all"
	}
	payload := map[string]any{
		"kind": "finding",
		"from": c.workerID,
		"to":   to,
		"body": body,
	}
	var out boardEntry
	if _, err := c.doJSON(ctx, http.MethodPost, "/v1/board/entries", payload, &out); err != nil {
		return boardEntry{}, err
	}
	return out, nil
}

func (c *boardClient) claimFiles(ctx context.Context, paths []string) ([]map[string]any, bool, error) {
	if len(paths) == 0 {
		return nil, false, errors.New("paths is required")
	}
	payload := map[string]any{
		"worker":      c.workerID,
		"paths":       paths,
		"ttl_seconds": defaultBoardClaimTTLSeconds,
	}
	var out []map[string]any
	status, err := c.doJSON(ctx, http.MethodPost, "/v1/board/claims", payload, &out)
	if err != nil {
		return nil, status == http.StatusConflict, err
	}
	return out, false, nil
}

func (c *boardClient) fetchUpdates(ctx context.Context, sinceSeq int64) ([]boardEntry, []liveOracleArtifact, int64, error) {
	q := url.Values{}
	q.Set("since_seq", strconv.FormatInt(sinceSeq, 10))
	q.Set("exclude_from", c.workerID)
	q.Set("to", c.workerID)
	q.Set("limit", strconv.Itoa(boardPollLimit))

	var raw []boardEntry
	if _, err := c.doJSON(ctx, http.MethodGet, "/v1/board/entries?"+q.Encode(), nil, &raw); err != nil {
		return nil, nil, sinceSeq, err
	}

	nextSeq := sinceSeq
	filtered := make([]boardEntry, 0, len(raw))
	var oracles []liveOracleArtifact
	self := normalizeBoardTarget(c.workerID)
	for _, e := range raw {
		if e.Seq > nextSeq {
			nextSeq = e.Seq
		}
		if self != "" && normalizeBoardTarget(e.From) == self {
			continue
		}
		if !boardMatchesTarget(e.To, self) {
			continue
		}
		if e.Kind == "artifact" {
			if oa, ok := parseOracleArtifact(e); ok {
				oracles = append(oracles, oa)
			}
			continue
		}
		if e.Kind != "finding" && e.Kind != "message" {
			continue
		}
		filtered = append(filtered, e)
	}
	return filtered, oracles, nextSeq, nil
}

func isSafeOracleFilename(name string) bool {
	if name == "" || name != strings.TrimSpace(name) {
		return false
	}
	if strings.Contains(name, "..") || strings.ContainsAny(name, `/\`) {
		return false
	}
	if filepath.Base(name) != name {
		return false
	}
	return validOracleFilenameRe.MatchString(name)
}

func parseOracleArtifact(e boardEntry) (liveOracleArtifact, bool) {
	if e.Kind != "artifact" || len(e.Metadata) == 0 {
		return liveOracleArtifact{}, false
	}
	filename := e.Metadata[oracleFileMetaKey]
	if !isSafeOracleFilename(filename) {
		return liveOracleArtifact{}, false
	}
	if strings.TrimSpace(e.Body) == "" {
		return liveOracleArtifact{}, false
	}
	wantSHA := strings.TrimSpace(e.Metadata[oracleSHA256MetaKey])
	gotSHA := sha256Hex([]byte(e.Body))
	if wantSHA != "" && !strings.EqualFold(wantSHA, gotSHA) {
		return liveOracleArtifact{}, false
	}
	return liveOracleArtifact{
		Seq:      e.Seq,
		Filename: filename,
		SHA256:   gotSHA,
		Content:  e.Body,
	}, true
}

func formatLiveOracleBanner(filename string) string {
	return fmt.Sprintf("[LIVE ORACLE INJECTED: %s (read-only) written to /workspace. Run \"go test -race -timeout 15s ./...\" against it and fix all failures before calling done.]", filename)
}

func formatBoardFooterWithOracles(entries []boardEntry, oracleBanners []string) string {
	updates := formatBoardUpdates(entries)
	if len(oracleBanners) == 0 {
		return updates
	}
	bannerBlock := strings.Join(oracleBanners, "\n")
	if updates == "" {
		return bannerBlock
	}
	return updates + "\n" + bannerBlock
}

func (c *boardClient) doJSON(ctx context.Context, method, path string, in, out any) (int, error) {
	reqCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return 0, err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(reqCtx, method, c.baseURL+path, body)
	if err != nil {
		return 0, err
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBoardRespBytes))
	if err != nil {
		return resp.StatusCode, err
	}
	if resp.StatusCode >= 300 {
		var apiErr struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(raw, &apiErr) == nil && apiErr.Error != "" {
			return resp.StatusCode, fmt.Errorf("board http %d: %s", resp.StatusCode, apiErr.Error)
		}
		return resp.StatusCode, fmt.Errorf("board http %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if out != nil && len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			return resp.StatusCode, fmt.Errorf("decode board response: %w", err)
		}
	}
	return resp.StatusCode, nil
}

func formatBoardUpdates(entries []boardEntry) string {
	if len(entries) == 0 {
		return ""
	}
	var sb strings.Builder
	sb.WriteString(liveBoardFooterHeader)
	sb.WriteByte('\n')
	for i, e := range entries {
		body := strings.TrimSpace(e.Body)
		if len(body) > maxBoardEntryChars {
			body = body[:maxBoardEntryChars] + "..."
		}
		to := normalizeBoardTarget(e.To)
		var line string
		if to != "" && to != "all" {
			line = fmt.Sprintf("- [#%d %s from %s -> @%s]: %s\n", e.Seq, e.Kind, e.From, to, body)
		} else {
			line = fmt.Sprintf("- [#%d %s from %s]: %s\n", e.Seq, e.Kind, e.From, body)
		}
		if sb.Len()+len(line) > maxBoardFooterChars && i > 0 {
			sb.WriteString("- ... (additional updates truncated)\n")
			break
		}
		sb.WriteString(line)
	}
	return strings.TrimRight(sb.String(), "\n")
}

func normalizeBoardTarget(s string) string {
	return strings.TrimPrefix(strings.TrimSpace(s), "@")
}

func boardMatchesTarget(entryTo, self string) bool {
	to := normalizeBoardTarget(entryTo)
	if to == "" || to == "all" || self == "" {
		return true
	}
	return to == self
}
