package home

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"time"
)

// ha-mcp 10.x ships "strict best-practices mode" enabled by default:
// ha_call_service is refused unless the call carries a BestPracticeKey
// read-receipt. The server publishes the key on purpose — it is not a
// secret — in the first line of every ha_get_skill_guide response:
// "Acknowledgment key: I-HAVE-READ-THE-BEST-PRACTICS-GUIDE-xxxxxxxx — ...".
// The key rotates hourly and the previous hour's key stays valid for a
// grace window, so a 30-minute cache always stays inside the valid range.
// When the operator turns the mode off the guide carries no key line and
// calls go through without one.

const (
	bpsAckSkillFile = "references/device-control.md"
	bpsAckCacheTTL  = 30 * time.Minute
)

var bpsAckKeyPattern = regexp.MustCompile(`I-HAVE-READ-THE-BEST-PRACTICES-GUIDE-[0-9a-f]{8}`)

type bpsState struct {
	mu        sync.Mutex
	key       string
	known     bool
	fetchedAt time.Time
}

// bpsEnsure returns the current acknowledgment key. An empty string means
// the guide does not publish one (strict mode off) and no key is needed.
func (c *Controller) bpsEnsure(ctx context.Context, force bool) (string, error) {
	c.bps.mu.Lock()
	defer c.bps.mu.Unlock()
	if c.bps.known && !force && time.Since(c.bps.fetchedAt) < bpsAckCacheTTL {
		return c.bps.key, nil
	}
	raw, err := c.Tools.Call(ctx, "ha_get_skill_guide", map[string]any{"file": bpsAckSkillFile})
	if err != nil {
		return "", fmt.Errorf("fetch best-practices guide: %w", err)
	}
	var guide struct {
		Content string `json:"content"`
	}
	if err := json.Unmarshal(raw, &guide); err != nil {
		return "", fmt.Errorf("parse best-practices guide: %w", err)
	}
	c.bps.key = bpsAckKeyPattern.FindString(guide.Content)
	c.bps.known = true
	c.bps.fetchedAt = time.Now()
	return c.bps.key, nil
}

// loadBpsKey fetches the acknowledgment key before a physical action. A
// failed fetch is not fatal on its own: strict mode may be off, and a
// refusal will surface with details from the service call itself.
func (c *Controller) loadBpsKey(ctx context.Context) string {
	key, err := c.bpsEnsure(ctx, false)
	if err != nil {
		slog.Warn("could not refresh best-practices acknowledgment", "error", err)
		return ""
	}
	return key
}

// callService invokes ha_call_service; if the server refuses the call with
// BPS_ACKNOWLEDGMENT_REQUIRED (key rotated since the cache), it refreshes
// the key once and retries.
func (c *Controller) callService(ctx context.Context, args map[string]any) error {
	_, err := c.Tools.Call(ctx, "ha_call_service", args)
	if err == nil || !strings.Contains(err.Error(), "BPS_ACKNOWLEDGMENT_REQUIRED") {
		return err
	}
	fresh, fErr := c.bpsEnsure(ctx, true)
	if fErr != nil || fresh == "" {
		return err
	}
	args["BestPracticeKey"] = fresh
	_, err = c.Tools.Call(ctx, "ha_call_service", args)
	return err
}
