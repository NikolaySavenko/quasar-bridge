package bridge

import (
	"context"
	"errors"
	"testing"

	"github.com/coder/websocket"
	"github.com/skrashevich/quasar-bridge/internal/llm"
)

// Each agent speaks with its own voice, errors included; the displayed answer
// and the main LLM stay untouched.
func TestAgentVoice(t *testing.T) {
	answer := func(text string, err error) completionFunc {
		return func(context.Context, []llm.Message, bool) (string, error) { return text, err }
	}
	for _, tc := range []struct{ name, agent, voice, want string }{
		{"jarvis", "jarvis", "zahar", `<speaker voice="zahar">Ответ.`},
		{"friday", "friday", "jane", `<speaker voice="jane">Ответ.`},
		{"agent error", "broken", "ermil", `<speaker voice="ermil">Сейчас не получилось получить ответ локальной модели.`},
		{"agent without voice", "plain", "", "Ответ."},
		{"main LLM", "", "", "Ответ."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := &Engine{LLM: answer("Ответ.", nil), Agents: map[string]*Agent{}}
			if tc.agent != "" {
				var err error
				if tc.agent == "broken" {
					err = errors.New("503")
				}
				e.Agents[tc.agent] = &Agent{LLM: answer("Ответ.", err), Voice: tc.voice}
			}
			cfg := agentRouting()
			cfg.Rules = []RoutingRule{{Name: "r", Route: "llm", Agent: tc.agent, Match: RoutingMatch{ContainsAny: []string{"звук"}}}}
			if err := e.SetRouting(cfg); err != nil {
				t.Fatal(err)
			}
			n, up, down := soundSession(t, e)
			if err := n.Client(t.Context(), websocket.MessageBinary, soundInput("voice")); err != nil {
				t.Fatal(err)
			}
			if got := nextSoundFrame(t, up).Client.GetEvent().GetTtsGenerate().GetText(); got != tc.want {
				t.Fatalf("synthesis = %q, want %q", got, tc.want)
			}
			for {
				r := nextSoundFrame(t, down).Server.GetEvent().GetAliceResponse()
				if r == nil {
					continue
				}
				if got := r.GetResponse().GetCards()[0].GetText(); got != r.GetVoiceResponse().GetOutputSpeech().GetText() || len(got) > 0 && got[0] == '<' {
					t.Fatalf("markup leaked into the displayed answer: %q", got)
				}
				return
			}
		})
	}
}
