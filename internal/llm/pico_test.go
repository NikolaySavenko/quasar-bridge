package llm

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func picoTestServer(t *testing.T, handle func(conn *websocket.Conn, r *http.Request)) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/pico/ws" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer secret-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		handle(conn, r)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func picoWSURL(srv *httptest.Server) string {
	return "ws" + strings.TrimPrefix(srv.URL, "http") + "/pico/ws"
}

func picoSend(t *testing.T, conn *websocket.Conn, env picoEnvelope) {
	t.Helper()
	data, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.Write(context.Background(), websocket.MessageText, data); err != nil {
		t.Fatal(err)
	}
}

func TestPicoClientComplete(t *testing.T) {
	var gotSession, gotContent, gotType string
	srv := picoTestServer(t, func(conn *websocket.Conn, r *http.Request) {
		gotSession = r.URL.Query().Get("session_id")
		_, data, err := conn.Read(context.Background())
		if err != nil {
			return
		}
		var in picoEnvelope
		if err := json.Unmarshal(data, &in); err != nil {
			t.Errorf("bad inbound envelope: %v", err)
			return
		}
		gotType, gotContent = in.Type, in.Payload.Content

		// reasoning, tool preview and placeholder must be ignored
		picoSend(t, conn, picoEnvelope{Type: "message.create", SessionID: "bridge-orion", Payload: picoPayload{Kind: "thought", Content: "думаю"}})
		picoSend(t, conn, picoEnvelope{Type: "message.update", SessionID: "bridge-orion", Payload: picoPayload{Kind: "tool_calls", Content: "ищу"}})
		picoSend(t, conn, picoEnvelope{Type: "message.create", SessionID: "bridge-orion", Payload: picoPayload{Placeholder: true, Content: "…"}})
		picoSend(t, conn, picoEnvelope{Type: "typing.start", SessionID: "bridge-orion"})
		// a message of another session must be ignored
		picoSend(t, conn, picoEnvelope{Type: "message.create", SessionID: "other", Payload: picoPayload{Content: "чужое"}})
		// the answer is edited in place: take the final text
		picoSend(t, conn, picoEnvelope{Type: "message.create", SessionID: "bridge-orion", Payload: picoPayload{Content: "Готово: **два**"}})
		picoSend(t, conn, picoEnvelope{Type: "message.update", SessionID: "bridge-orion", Payload: picoPayload{Content: "Готово: **два** ответа"}})
		// keep the connection open until the client settles
		time.Sleep(2 * time.Second)
	})

	client := &PicoClient{URL: picoWSURL(srv), Token: "secret-token", SessionID: "bridge-orion", Timeout: 5 * time.Second}
	answer, err := client.Complete(context.Background(), []Message{
		{Role: "system", Content: "ignored"},
		{Role: "user", Content: "как дела?"},
	}, false)
	if err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if answer != "Готово: два ответа" {
		t.Errorf("answer = %q", answer)
	}
	if gotType != "message.send" || gotContent != "как дела?" || gotSession != "bridge-orion" {
		t.Errorf("sent %q %q session %q", gotType, gotContent, gotSession)
	}
}

func TestPicoClientErrorFrame(t *testing.T) {
	srv := picoTestServer(t, func(conn *websocket.Conn, r *http.Request) {
		if _, _, err := conn.Read(context.Background()); err != nil {
			return
		}
		picoSend(t, conn, picoEnvelope{Type: "error", SessionID: "bridge-orion", Payload: picoPayload{Code: "empty_content", Message: "пустой ответ"}})
	})
	client := &PicoClient{URL: picoWSURL(srv), Token: "secret-token", SessionID: "bridge-orion", Timeout: 5 * time.Second}
	_, err := client.Complete(context.Background(), []Message{{Role: "user", Content: "привет"}}, false)
	if err == nil || !strings.Contains(err.Error(), "empty_content") {
		t.Fatalf("err = %v", err)
	}
}

func TestPicoClientAuthAndTimeout(t *testing.T) {
	silent := picoTestServer(t, func(conn *websocket.Conn, r *http.Request) {
		for {
			if _, _, err := conn.Read(context.Background()); err != nil {
				return
			}
		}
	})
	bad := &PicoClient{URL: picoWSURL(silent), Token: "wrong", Timeout: time.Second}
	if _, err := bad.Complete(context.Background(), []Message{{Role: "user", Content: "привет"}}, false); err == nil || !strings.Contains(err.Error(), "pico connection failed") {
		t.Fatalf("auth err = %v", err)
	}

	slow := &PicoClient{URL: picoWSURL(silent), Token: "secret-token", Timeout: 150 * time.Millisecond}
	if _, err := slow.Complete(context.Background(), []Message{{Role: "user", Content: "привет"}}, false); err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("timeout err = %v", err)
	}

	if _, err := (&PicoClient{URL: "http://example/v1", Token: "secret-token"}).Complete(context.Background(), []Message{{Role: "user", Content: "привет"}}, false); err == nil {
		t.Fatal("expected error for http URL")
	}
}

// The reader may drop its error once the context is done, so the wait itself has
// to watch the context. Many calls at once make that race certain to show.
func TestPicoClientReturnsWhenContextEnds(t *testing.T) {
	silent := picoTestServer(t, func(conn *websocket.Conn, r *http.Request) {
		_, _, _ = conn.Read(context.Background())
		_, _, _ = conn.Read(context.Background())
	})
	const calls = 32
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 2*calls)
	for range calls {
		for _, timeout := range []time.Duration{300 * time.Millisecond, time.Minute} {
			go func() {
				client := &PicoClient{URL: picoWSURL(silent), Token: "secret-token", Timeout: timeout}
				_, err := client.Complete(ctx, []Message{{Role: "user", Content: "привет"}}, false)
				done <- err
			}()
		}
	}
	time.AfterFunc(600*time.Millisecond, cancel)
	deadline := time.After(10 * time.Second)
	for i := range 2 * calls {
		select {
		case err := <-done:
			if err == nil {
				t.Fatal("expected an error without an answer")
			}
		case <-deadline:
			t.Fatalf("%d of %d calls never returned", 2*calls-i, 2*calls)
		}
	}
}

func TestPicoSpeech(t *testing.T) {
	cases := map[string]string{
		"**Жирный** текст":                       "Жирный текст",
		"# Заголовок\n- пункт один\n- пункт два": "Заголовок пункт один пункт два",
		"ссылка [тут](https://example.com)":      "ссылка тут",
		"```код```": "код",
		"":          "",
	}
	for in, want := range cases {
		if got := picoSpeech(in); got != want {
			t.Errorf("picoSpeech(%q) = %q, want %q", in, got, want)
		}
	}
}
