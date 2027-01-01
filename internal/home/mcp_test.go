package home

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"
)

func TestMCPReadsSSEStructuredResultAndRejectsToolErrors(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			ID     int64  `json:"id"`
			Method string `json:"method"`
			Params struct {
				Name      string         `json:"name"`
				Arguments map[string]any `json:"arguments"`
			} `json:"params"`
		}
		if err := json.UnmarshalRead(r.Body, &body); err != nil {
			t.Fatal(err)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		if body.Method == "initialize" {
			fmt.Fprintf(w, "event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":%d,\"result\":{\"protocolVersion\":\"2025-03-26\"}}\n\n", body.ID)
			return
		}
		if body.Params.Name == "ha_get_state" && body.Params.Arguments["entity_id"] == "light.office" {
			fmt.Fprintf(w, "event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":%d,\"result\":{\"structuredContent\":{\"data\":{\"entity_id\":\"light.office\",\"state\":\"on\"}},\"isError\":false}}\n\n", body.ID)
		} else {
			fmt.Fprintf(w, "event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":%d,\"result\":{\"isError\":true,\"content\":[{\"type\":\"text\",\"text\":\"service failed\"}]}}\n\n", body.ID)
		}
	}))
	defer s.Close()
	c := MCP{URL: s.URL}
	got, err := c.Call(t.Context(), "ha_get_state", map[string]any{"entity_id": "light.office"})
	if err != nil || string(got) != `{"data":{"entity_id":"light.office","state":"on"}}` {
		t.Fatalf("result=%s err=%v", got, err)
	}
	if _, err := c.Call(t.Context(), "unknown_tool", nil); err == nil {
		t.Fatal("HTTP 200 tool error treated as success")
	}
}

func TestMCPAllowsConcurrentIndependentReads(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	arrived := make(chan struct{}, 2)
	release := make(chan struct{})
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var b struct {
			ID     int64  `json:"id"`
			Method string `json:"method"`
		}
		_ = json.UnmarshalRead(r.Body, &b)
		if b.Method != "initialize" {
			arrived <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
		fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"structuredContent":{"success":true}}}`, b.ID)
	}))
	defer s.Close()
	c := MCP{URL: s.URL}
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() { _, _ = c.Call(ctx, "ha_get_state", nil) })
	}
	for range 2 {
		select {
		case <-arrived:
		case <-ctx.Done():
			close(release)
			wg.Wait()
			t.Fatal("independent reads serialized")
		}
	}
	close(release)
	wg.Wait()
}

func TestMCPRetriesTransientFlakinessWithFreshSession(t *testing.T) {
	delay := mcpRetryDelay
	mcpRetryDelay = 5 * time.Millisecond
	defer func() { mcpRetryDelay = delay }()
	var mu sync.Mutex
	flakyCalls, initializeCount := 0, 0
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var b struct {
			ID     int64  `json:"id"`
			Method string `json:"method"`
		}
		_ = json.UnmarshalRead(r.Body, &b)
		var firstFlaky bool
		mu.Lock()
		if b.Method == "initialize" {
			initializeCount++
		} else {
			flakyCalls++
			firstFlaky = flakyCalls == 1
		}
		mu.Unlock()
		if b.Method != "initialize" && firstFlaky {
			// HA endpoint dropping the request: HTTP 200 with an empty body.
			w.WriteHeader(http.StatusOK)
			return
		}
		if b.Method == "initialize" {
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"protocolVersion":"2025-03-26"}}`, b.ID)
			return
		}
		fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"structuredContent":{"data":{"entity_id":"light.office","state":"on"}},"isError":false}}`, b.ID)
	}))
	defer s.Close()
	c := MCP{URL: s.URL}
	got, err := c.Call(t.Context(), "ha_get_state", map[string]any{"entity_id": "light.office"})
	if err != nil || string(got) != `{"data":{"entity_id":"light.office","state":"on"}}` {
		t.Fatalf("result=%s err=%v", got, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if initializeCount != 2 {
		t.Fatalf("initialize count = %d, want 2 (fresh session on retry)", initializeCount)
	}
}

func TestMCPDoesNotRetryProtocolFailures(t *testing.T) {
	var toolCalls int
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var b struct {
			ID     int64  `json:"id"`
			Method string `json:"method"`
		}
		_ = json.UnmarshalRead(r.Body, &b)
		if b.Method != "initialize" {
			toolCalls++
		}
		if b.Method == "initialize" {
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"protocolVersion":"2025-03-26"}}`, b.ID)
			return
		}
		fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"isError":true,"content":[{"type":"text","text":"no such light"}]}}`, b.ID)
	}))
	defer s.Close()
	c := MCP{URL: s.URL}
	if _, err := c.Call(t.Context(), "ha_call_service", nil); err == nil {
		t.Fatal("tool error treated as success")
	}
	if toolCalls != 1 {
		t.Fatalf("tool calls = %d, want 1 (no retry for protocol-level failures)", toolCalls)
	}
}

func TestToolErrorDetailKeepsWholeLetters(t *testing.T) {
	// Cyrillic letters take two bytes, so one of these two cuts falls inside a letter.
	for _, pad := range []string{"", "a"} {
		raw := `{"isError":true,"content":[{"type":"text","text":"` + pad + strings.Repeat("я", 400) + `"}]}`
		_, err := toolResult("ha_search", jsontext.Value(raw))
		if err == nil || !utf8.ValidString(err.Error()) || !strings.HasSuffix(err.Error(), "я…") {
			t.Fatalf("error=%q", err)
		}
	}
}
