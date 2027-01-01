package home

import (
	"context"
	"encoding/json/jsontext"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/skrashevich/quasar-bridge/internal/llm"
)

func sampleDirectEntities() []Entity {
	return []Entity{
		{ID: "climate.dhw", Name: "Горячая вода", Area: "Кухня", State: "heat", Aliases: []string{"Колонка", "Газовая колонка"}},
		{ID: "climate.heating", Name: "Отопление", Area: "Кухня", State: "heat", Aliases: []string{"Котёл", "Котел"}},
		{ID: "climate.bedroom_ac", Name: "Кондиционер в спальне", Area: "Спальня", State: "off"},
		{ID: "light.kitchen_strip", Name: "Подсветка над столом", Area: "Кухня", State: "off"},
		{ID: "light.hall_lamp", Name: "Лампа", Area: "Прихожая", State: "off"},
		{ID: "light.bedroom_lamp", Name: "Лампа", Area: "Спальня", State: "off"},
	}
}

func TestDirectOnOffAndSetpointMatching(t *testing.T) {
	c := &Controller{Direct: true}
	c.setNameIndex(sampleDirectEntities())

	// Unique friendly name with Russian case inflection hits fast-path.
	plan, e, ok := c.directOnOffPlan("Алиса, включи подсветку над столом")
	if !ok || e.ID != "light.kitchen_strip" || len(plan.Actions) != 1 || plan.Actions[0].Service != "turn_on" {
		t.Fatalf("expected direct on/off hit, got ok=%v e=%+v plan=%+v", ok, e, plan)
	}

	// Duplicate names must never hit direct fast-path.
	if _, _, ok := c.directOnOffPlan("включи лампу"); ok {
		t.Fatal("ambiguous duplicate device name must fall back to planner")
	}

	for _, tc := range []struct {
		text   string
		wantID string
		wantT  float64
	}{
		{"сделай колонку 41", "climate.dhw", 41},
		{"поставь колонку на 42 градуса", "climate.dhw", 42},
		{"Алиса, сделай температуру в колонке 39", "climate.dhw", 39},
		{"установи горячую воду 40", "climate.dhw", 40},
		{"сделай котёл 22", "climate.heating", 22},
		{"поставь отопление на 21,5", "climate.heating", 21.5},
	} {
		plan, e, ok := c.directSetpointPlan(tc.text)
		if !ok || e.ID != tc.wantID || len(plan.Actions) != 1 || plan.Actions[0].Service != "set_temperature" || plan.Actions[0].Data["temperature"] != tc.wantT {
			t.Fatalf("%q: got ok=%v entity=%s actions=%+v", tc.text, ok, e.ID, plan.Actions)
		}
	}

	// Relative adjustments and powered-off climate devices stay with the LLM planner.
	if _, _, ok := c.directSetpointPlan("сделай колонку теплее на 2 градуса"); ok {
		t.Fatal("relative temperature adjustment must not use direct setpoint")
	}
	if _, _, ok := c.directSetpointPlan("поставь кондиционер в спальне на 22"); ok {
		t.Fatal("powered-off climate entity must stay on LLM path for turn_on + set_temperature")
	}
}

func TestDirectSetpointExecutesWithoutLLMAndConfirmsTargetTemperature(t *testing.T) {
	oldInterval := setpointPollInterval
	setpointPollInterval = time.Millisecond
	t.Cleanup(func() { setpointPollInterval = oldInterval })

	var exposureChecks, stateReads int
	var gotWait any
	c := &Controller{
		Direct: true,
		Tools: toolFunc(func(_ context.Context, name string, args map[string]any) (jsontext.Value, error) {
			switch name {
			case "ha_get_skill_guide":
				return jsontext.Value(`{"success":true}`), nil
			case "ha_get_entity_exposure":
				exposureChecks++
				return jsontext.Value(`{"exposed_to":{"conversation":true}}`), nil
			case "ha_call_service":
				gotWait = args["wait"]
				return jsontext.Value(`{"success":true}`), nil
			case "ha_get_state":
				stateReads++
				if stateReads <= 2 {
					return jsontext.Value(`{"data":{"state":"heat","attributes":{"temperature":38}}}`), nil
				}
				return jsontext.Value(`{"data":{"state":"heat","attributes":{"temperature":41}}}`), nil
			default:
				t.Fatalf("unexpected tool %q", name)
				return nil, nil
			}
		}),
		Planner: plannerFunc(func(context.Context, []llm.Message, bool) (string, error) {
			t.Fatal("direct setpoint must not invoke LLM planner")
			return "", nil
		}),
	}
	c.setNameIndex(sampleDirectEntities())

	answer, err := c.Handle(t.Context(), "сделай колонку 41")
	if err != nil {
		t.Fatalf("Handle failed: %v", err)
	}
	if answer != "Готово: Горячая вода." {
		t.Fatalf("answer=%q, want %q", answer, "Готово: Горячая вода.")
	}
	if exposureChecks != 1 {
		t.Fatalf("expected fresh Assist exposure check before execution, got %d", exposureChecks)
	}
	if gotWait != false {
		t.Fatalf("expected wait=false for climate.set_temperature, got %#v", gotWait)
	}
	if stateReads != 3 {
		t.Fatalf("expected setpoint confirmation poll to read updated temperature, got %d reads", stateReads)
	}
}

// The index can name a device that is hidden from Assist or was switched off
// since the last refresh. Both commands must go on to the planner.
func TestDirectFallsBackToPlannerWhenTheIndexIsNotEnough(t *testing.T) {
	entities := []Entity{
		{ID: "switch.lamp", Name: "Торшер", State: "off"},
		{ID: "light.lamp", Name: "Торшер в гостиной", State: "off"},
		{ID: "climate.ac", Name: "Кондиционер", State: "heat"},
	}
	for _, tc := range []struct {
		name, text, plan string
		want             []string
	}{
		{"hidden device", "включи торшер", `{"domain":"light","service":"turn_on","entity_id":"light.lamp","data":{}}`, []string{"light.turn_on light.lamp"}},
		{"switched off since refresh", "поставь кондиционер на 22", `{"domain":"climate","service":"turn_on","entity_id":"climate.ac","data":{}},{"domain":"climate","service":"set_temperature","entity_id":"climate.ac","data":{"temperature":22}}`, []string{"climate.turn_on climate.ac", "climate.set_temperature climate.ac"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := map[string]string{"switch.lamp": "off", "light.lamp": "off", "climate.ac": "off"}
			var actions []string
			c := &Controller{Direct: true, Tools: toolFunc(func(_ context.Context, name string, args map[string]any) (jsontext.Value, error) {
				id, _ := args["entity_id"].(string)
				switch name {
				case "ha_search":
					var found []string
					for _, e := range entities {
						if strings.HasPrefix(e.ID, args["domain_filter"].(string)+".") {
							found = append(found, fmt.Sprintf(`{"entity_id":%q,"friendly_name":%q,"state":%q}`, e.ID, e.Name, state[e.ID]))
						}
					}
					return jsontext.Value(`{"entities":[` + strings.Join(found, ",") + `]}`), nil
				case "ha_get_entity_exposure":
					return jsontext.Value(fmt.Sprintf(`{"exposed_to":{"conversation":%t}}`, id != "switch.lamp")), nil
				case "ha_call_service":
					actions = append(actions, fmt.Sprintf("%s.%s %s", args["domain"], args["service"], id))
					state[id] = "on"
					return jsontext.Value(`{"success":true}`), nil
				case "ha_get_state":
					return jsontext.Value(fmt.Sprintf(`{"data":{"state":%q,"attributes":{"temperature":22}}}`, state[id])), nil
				}
				return jsontext.Value(`{"success":true}`), nil
			}), Planner: plannerFunc(func(context.Context, []llm.Message, bool) (string, error) {
				return `{"answer":"","actions":[` + tc.plan + `]}`, nil
			})}
			c.setNameIndex(entities)
			if _, err := c.Handle(t.Context(), tc.text); err != nil || !slices.Equal(actions, tc.want) {
				t.Fatalf("actions = %q, err = %v, want %q", actions, err, tc.want)
			}
		})
	}
}

func TestDirectCommandSendsBpsKey(t *testing.T) {
	f := &bpsFixture{guideQueue: []string{bpsTestKeyA}, acceptKey: bpsTestKeyA, state: "off"}
	c := &Controller{Tools: f, Direct: true, Planner: plannerFunc(func(context.Context, []llm.Message, bool) (string, error) {
		t.Error("planner called for an exact name")
		return "", nil
	})}
	c.setNameIndex([]Entity{{ID: "light.office", Name: "Свет в кабинете", State: "off"}})
	if _, err := c.Handle(t.Context(), "Включи свет в кабинете"); err != nil {
		t.Fatal(err)
	}
	if f.actions != 1 || f.lastService != bpsTestKeyA {
		t.Fatalf("actions=%d key=%q", f.actions, f.lastService)
	}
}
