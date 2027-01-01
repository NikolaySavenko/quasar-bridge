package home

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"sync"
	"testing"

	"github.com/skrashevich/quasar-bridge/internal/llm"
)

const (
	bpsTestKeyA = "I-HAVE-READ-THE-BEST-PRACTICES-GUIDE-12345678"
	bpsTestKeyB = "I-HAVE-READ-THE-BEST-PRACTICES-GUIDE-99999999"
)

func bpsTestGuideContent(key string) string {
	if key == "" {
		return "device-control reference without strict mode"
	}
	return "Acknowledgment key: " + key + " — strict best-practices mode is ON; pass this exact value as the BestPracticeKey argument on the gated tools."
}

// bpsFixture emulates an ha-mcp server with strict best-practices mode:
// the skill guide publishes a key and ha_call_service refuses calls that
// do not carry the currently valid key. Handle() calls guides() first
// (two ha_get_skill_guide fetches), so guideQueue is a FIFO per fetch with
// the last entry repeating.
type bpsFixture struct {
	mu          sync.Mutex
	guideQueue  []string
	acceptKey   string // key the service currently accepts
	rejectKey   bool   // refuse a call that carries BestPracticeKey at all
	state       string
	actions     int
	guideHits   int
	keyChecked  bool
	lastService string // BestPracticeKey seen on the last accepted call
}

func (f *bpsFixture) nextGuideKey() string {
	if len(f.guideQueue) <= 1 {
		if len(f.guideQueue) == 1 {
			return f.guideQueue[0]
		}
		return ""
	}
	key := f.guideQueue[0]
	f.guideQueue = f.guideQueue[1:]
	return key
}

func (f *bpsFixture) Call(ctx context.Context, name string, args map[string]any) (jsontext.Value, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	marshal := func(value any) (jsontext.Value, error) {
		data, err := json.Marshal(value)
		return data, err
	}
	switch name {
	case "ha_get_skill_guide":
		f.guideHits++
		return marshal(map[string]any{"success": true, "content": bpsTestGuideContent(f.nextGuideKey())})
	case "ha_call_service":
		f.actions++
		if args["entity_id"] != "light.office" || args["domain"] != "light" || args["service"] != "turn_on" {
			panic("wrong service target")
		}
		got, _ := args["BestPracticeKey"].(string)
		_, present := args["BestPracticeKey"]
		if f.rejectKey && present {
			panic("unexpected BestPracticeKey argument")
		}
		if got != f.acceptKey {
			return nil, fmt.Errorf(`Home Assistant tool ha_call_service failed: {"code": "BPS_ACKNOWLEDGMENT_REQUIRED", "suggestion": "call ha_get_skill_guide and retry with BestPracticeKey"}`)
		}
		f.keyChecked = true
		f.lastService = got
		f.state = "on"
		return marshal(map[string]any{"success": true})
	case "ha_get_state":
		return marshal(map[string]any{"data": map[string]any{"entity_id": "light.office", "state": f.state}})
	case "ha_search":
		return marshal(map[string]any{"entities": []any{map[string]any{"entity_id": "light.office", "friendly_name": "Свет в кабинете", "state": f.state, "area_id": "kabinet"}}, "has_more": false})
	case "ha_get_entity_exposure":
		return marshal(map[string]any{"success": true, "exposed_to": map[string]any{"conversation": true}})
	case "ha_list_floors_areas":
		return marshal(map[string]any{"success": true, "floor_count": 0, "area_count": 1, "unassigned_count": 0, "floors": []any{}, "unassigned_areas": []any{map[string]any{"aliases": []string{}, "area_id": "kabinet", "floor_id": nil, "name": "Кабинет"}}})
	default:
		panic("unexpected tool " + name)
	}
}

func bpsTestController(f *bpsFixture) *Controller {
	return &Controller{Tools: f, Domains: []string{"light"}, Planner: plannerFunc(func(context.Context, []llm.Message, bool) (string, error) {
		return `{"answer":"Готово","actions":[{"domain":"light","service":"turn_on","entity_id":"light.office","data":{}}]}`, nil
	})}
}

func TestHomeSendsBpsKeyWithServiceCall(t *testing.T) {
	f := &bpsFixture{guideQueue: []string{bpsTestKeyA}, acceptKey: bpsTestKeyA, state: "off"}
	answer, err := bpsTestController(f).Handle(t.Context(), "Включи свет в кабинете")
	if err != nil {
		t.Fatalf("answer=%q error=%v", answer, err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.actions != 1 || !f.keyChecked || f.lastService != bpsTestKeyA {
		t.Fatalf("actions=%d keyChecked=%v lastService=%q", f.actions, f.keyChecked, f.lastService)
	}
}

func TestHomeRetriesAfterBpsKeyRotation(t *testing.T) {
	// Fetch order inside Handle: guides() x2, then the prefetch. The key
	// rotates after the prefetch: the first attempt with the stale key is
	// refused, the forced refresh publishes the new key, the retry passes.
	f := &bpsFixture{guideQueue: []string{bpsTestKeyA, bpsTestKeyA, bpsTestKeyA, bpsTestKeyB}, acceptKey: bpsTestKeyB, state: "off"}
	_, err := bpsTestController(f).Handle(t.Context(), "Включи свет в кабинете")
	if err != nil {
		t.Fatalf("error=%v", err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.actions != 2 {
		t.Fatalf("service calls=%d want=2", f.actions)
	}
	if f.guideHits != 4 {
		t.Fatalf("guide fetches=%d want=4 (guides x2 + prefetch + forced refresh)", f.guideHits)
	}
	if f.lastService != bpsTestKeyB {
		t.Fatalf("last service key=%q want=%q", f.lastService, bpsTestKeyB)
	}
}

func TestHomeNoKeyWhenStrictModeOff(t *testing.T) {
	// No acknowledgment line in the guide: the service must not receive a
	// BestPracticeKey argument at all.
	f := &bpsFixture{guideQueue: []string{""}, rejectKey: true, acceptKey: "", state: "off"}
	answer, err := bpsTestController(f).Handle(t.Context(), "Включи свет в кабинете")
	if err != nil {
		t.Fatalf("answer=%q error=%v", answer, err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.actions != 1 {
		t.Fatalf("actions=%d want=1", f.actions)
	}
}

func TestHomeCachesBpsKeyBetweenRequests(t *testing.T) {
	f := &bpsFixture{guideQueue: []string{bpsTestKeyA}, acceptKey: bpsTestKeyA, state: "off"}
	c := bpsTestController(f)
	for range 2 {
		if _, err := c.Handle(t.Context(), "Включи свет в кабинете"); err != nil {
			t.Fatal(err)
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	// First Handle: guides() x2 + one prefetch. Second Handle: both cached.
	if f.guideHits != 3 {
		t.Fatalf("guide fetches=%d want=3 (cached within TTL)", f.guideHits)
	}
	if f.actions != 2 {
		t.Fatalf("service calls=%d want=2", f.actions)
	}
}
