package llm

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
)

// PicoClient talks to a PicoClaw agent through its "pico" WebSocket channel.
// One Complete call opens a connection, sends the last user message and waits
// for the agent's answer. PicoClaw keeps the dialogue history for the session
// on its side, so every call sends only the new user text.
type PicoClient struct {
	// URL is the PicoClaw Pico channel endpoint, e.g. ws://host:18790/pico/ws.
	URL       string
	Token     string
	SessionID string
	// Timeout limits the whole exchange; zero means DefaultPicoTimeout.
	Timeout time.Duration
}

const (
	// DefaultPicoTimeout leaves room for an agent turn with web tools.
	DefaultPicoTimeout = 90 * time.Second
	// picoSettleDelay waits for possible edits of the answer message after
	// the first final text; streaming and tool feedback edit it in place.
	picoSettleDelay = 600 * time.Millisecond
	picoReadLimit   = 4 << 20
	// picoSendTimeout bounds the message.send write.
	picoSendTimeout = 10 * time.Second
)

// picoEnvelope mirrors the Pico Protocol wire format (pkg/channels/pico).
type picoEnvelope struct {
	Type      string      `json:"type"`
	ID        string      `json:"id,omitempty"`
	SessionID string      `json:"session_id,omitempty"`
	Timestamp int64       `json:"timestamp,omitempty"`
	Payload   picoPayload `json:"payload"`
}

type picoPayload struct {
	Content     string `json:"content,omitempty"`
	Kind        string `json:"kind,omitempty"`
	Thought     bool   `json:"thought,omitempty"`
	Placeholder bool   `json:"placeholder,omitempty"`
	Code        string `json:"code,omitempty"`
	Message     string `json:"message,omitempty"`
}

// Complete sends the last user message to the PicoClaw agent and returns the
// text of its answer.
func (c *PicoClient) Complete(ctx context.Context, messages []Message, structured bool) (string, error) {
	if structured {
		return "", errors.New("pico API does not support structured output")
	}
	text := picoUserText(messages)
	if text == "" {
		return "", errors.New("pico API requires a user message")
	}
	target, err := c.endpoint()
	if err != nil {
		return "", err
	}
	timeout := c.Timeout
	if timeout <= 0 {
		timeout = DefaultPicoTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	headers := http.Header{}
	if c.Token != "" {
		headers.Set("Authorization", "Bearer "+c.Token)
	}
	conn, _, err := websocket.Dial(ctx, target, &websocket.DialOptions{HTTPHeader: headers})
	if err != nil {
		return "", fmt.Errorf("pico connection failed: %w", err)
	}
	defer conn.CloseNow()
	conn.SetReadLimit(picoReadLimit)

	out := picoEnvelope{
		Type:      "message.send",
		ID:        uuid.NewString(),
		SessionID: c.SessionID,
		Timestamp: time.Now().UnixMilli(),
		Payload:   picoPayload{Content: text},
	}
	data, err := json.Marshal(out)
	if err != nil {
		return "", errors.New("cannot encode pico message")
	}
	sendCtx, sendCancel := context.WithTimeout(ctx, picoSendTimeout)
	err = conn.Write(sendCtx, websocket.MessageText, data)
	sendCancel()
	if err != nil {
		return "", fmt.Errorf("pico send failed: %w", err)
	}
	return c.readAnswer(ctx, conn)
}

// endpoint appends the session to the configured URL; the token stays in the
// Authorization header and never enters the URL.
func (c *PicoClient) endpoint() (string, error) {
	u, err := url.Parse(c.URL)
	if err != nil {
		return "", errors.New("invalid pico URL")
	}
	if c.SessionID != "" {
		q := u.Query()
		q.Set("session_id", c.SessionID)
		u.RawQuery = q.Encode()
	}
	return u.String(), nil
}

func picoUserText(messages []Message) string {
	for i := len(messages) - 1; i >= 0; i-- {
		if messages[i].Role == "user" && strings.TrimSpace(messages[i].Content) != "" {
			return messages[i].Content
		}
	}
	return ""
}

func (c *PicoClient) readAnswer(ctx context.Context, conn *websocket.Conn) (string, error) {
	type result struct {
		env picoEnvelope
		err error
	}
	frames := make(chan result, 16)
	go func() {
		for {
			_, data, err := conn.Read(ctx)
			if err != nil {
				select {
				case frames <- result{err: err}:
				case <-ctx.Done():
				}
				return
			}
			var env picoEnvelope
			if err := json.Unmarshal(data, &env); err != nil {
				continue
			}
			select {
			case frames <- result{env: env}:
			case <-ctx.Done():
				return
			}
		}
	}()

	var (
		content     string
		haveContent bool
		settle      <-chan time.Time
	)
	finish := func() (string, error) {
		text := picoSpeech(content)
		if text == "" {
			return "", errors.New("LLM returned an empty answer")
		}
		if err := ValidateAnswer(text); err != nil {
			return "", err
		}
		return text, nil
	}
	for {
		select {
		case <-settle:
			return finish()
		case <-ctx.Done():
			if haveContent {
				return finish()
			}
			return "", errors.New("pico answer timed out")
		case f := <-frames:
			if f.err != nil {
				if haveContent {
					return finish()
				}
				if ctx.Err() != nil {
					return "", errors.New("pico answer timed out")
				}
				return "", fmt.Errorf("pico connection closed: %w", f.err)
			}
			env := f.env
			if env.SessionID != "" && c.SessionID != "" && env.SessionID != c.SessionID {
				continue
			}
			switch env.Type {
			case "error":
				message := strings.TrimSpace(env.Payload.Message)
				if message == "" {
					message = "unknown error"
				}
				if code := strings.TrimSpace(env.Payload.Code); code != "" {
					message = code + ": " + message
				}
				return "", errors.New("pico error: " + message)
			case "message.create", "message.update":
				if !picoAnswerPayload(env.Payload) {
					continue
				}
				content = env.Payload.Content
				haveContent = true
				settle = time.After(picoSettleDelay)
			}
		}
	}
}

// picoAnswerPayload reports whether the message carries the agent's final
// answer rather than a placeholder, reasoning or tool call preview.
func picoAnswerPayload(p picoPayload) bool {
	if p.Placeholder || p.Thought {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(p.Kind)) {
	case "", "normal":
	default:
		return false
	}
	return strings.TrimSpace(p.Content) != ""
}

var picoLink = regexp.MustCompile(`\[([^\]]+)\]\(([^)]+)\)`)

// picoSpeech turns a chat answer into plain speech: the agent replies for
// messenger chats and may use Markdown, which the station would read aloud.
func picoSpeech(text string) string {
	text = picoLink.ReplaceAllString(text, "$1")
	text = strings.NewReplacer("**", "", "__", "", "`", "").Replace(text)
	lines := strings.Split(text, "\n")
	out := make([]string, 0, len(lines))
	for _, line := range lines {
		line = strings.TrimSpace(line)
		line = strings.TrimSpace(strings.TrimLeft(line, "#>"))
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "- ") || strings.HasPrefix(line, "* ") {
			line = strings.TrimSpace(line[2:])
		}
		if line != "" {
			out = append(out, line)
		}
	}
	return strings.TrimSpace(strings.Join(out, " "))
}
