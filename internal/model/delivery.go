package model

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Delivery batch states. A batch is the durable unit of one aggregation
// window: it collects the matching event ids of one subscription revision and
// reaches exactly one terminal wake decision, so a restart can always tell what
// was already delivered from what is still owed.
const (
	DeliveryBatchCollecting  = "collecting"
	DeliveryBatchDue         = "due"
	DeliveryBatchDispatching = "dispatching"
	DeliveryBatchDispatched  = "dispatched"
	DeliveryBatchBlocked     = "blocked"
)

// DeliveryPolicy is the frozen delivery protection of one subscription
// revision: a tumbling window that merges matching events into one wake, and a
// daily quiet period that suppresses wakes. It is stored with the revision, so a
// later edit governs only events received afterwards, and a batch already
// collecting keeps the policy it opened under.
//
// A nil policy, a zero window and no quiet period all mean "disabled", which is
// the behavior of every subscription that states none.
type DeliveryPolicy struct {
	// WindowSeconds is the tumbling window length. Zero disables aggregation.
	WindowSeconds int `json:"window-seconds"`
	// DND is the daily quiet period; nil disables it.
	DND *DNDWindow `json:"dnd,omitempty"`
}

// DNDWindow is one daily quiet period in an explicit IANA zone. Start and end
// are wall-clock HH:MM in that zone; an end at or before the start crosses
// midnight. The interval is half-open [start, end): the start instant is quiet,
// the end instant is awake.
type DNDWindow struct {
	Start string `json:"start"`
	End   string `json:"end"`
	TZ    string `json:"tz"`
}

// UnmarshalJSON decodes the two fields a delivery policy may state and refuses
// everything else: an unknown key or an explicit null is a configuration
// mistake, not a value to ignore. Semantic checks that need the time zone
// database live in Core, where the policy is frozen into a revision.
func (p *DeliveryPolicy) UnmarshalJSON(data []byte) error {
	if string(bytes.TrimSpace(data)) == "null" {
		return errors.New("delivery-policy must be an object, got null")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	for key := range fields {
		switch key {
		case "window-seconds", "dnd":
		default:
			return fmt.Errorf("unknown argument %q", "delivery-policy."+key)
		}
	}
	*p = DeliveryPolicy{}
	if raw, ok := fields["window-seconds"]; ok {
		if string(bytes.TrimSpace(raw)) == "null" {
			return errors.New("delivery-policy.window-seconds must be an integer of at least 0, got null")
		}
		if err := json.Unmarshal(raw, &p.WindowSeconds); err != nil {
			return fmt.Errorf("delivery-policy.window-seconds must be an integer: %w", err)
		}
	}
	if raw, ok := fields["dnd"]; ok {
		if string(bytes.TrimSpace(raw)) == "null" {
			return errors.New("delivery-policy.dnd must be an object, got null")
		}
		var dnd DNDWindow
		if err := json.Unmarshal(raw, &dnd); err != nil {
			return fmt.Errorf("delivery-policy.dnd: %w", err)
		}
		p.DND = &dnd
	}
	return nil
}

// UnmarshalJSON decodes the three fields a quiet period may state and refuses
// everything else, so a typo cannot silently widen a quiet period.
func (d *DNDWindow) UnmarshalJSON(data []byte) error {
	if string(bytes.TrimSpace(data)) == "null" {
		return errors.New("delivery-policy.dnd must be an object, got null")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	for key := range fields {
		switch key {
		case "start", "end", "tz":
		default:
			return fmt.Errorf("unknown argument %q", "delivery-policy.dnd."+key)
		}
	}
	*d = DNDWindow{}
	for _, field := range []struct {
		key    string
		target *string
	}{{"start", &d.Start}, {"end", &d.End}, {"tz", &d.TZ}} {
		raw, ok := fields[field.key]
		if !ok {
			continue
		}
		if string(bytes.TrimSpace(raw)) == "null" {
			return fmt.Errorf("delivery-policy.dnd.%s must be a string, got null", field.key)
		}
		if err := json.Unmarshal(raw, field.target); err != nil {
			return fmt.Errorf("delivery-policy.dnd.%s must be a string: %w", field.key, err)
		}
	}
	return nil
}

// DeliveryBatchSummary is the read-only delivery state a subscription listing
// carries: the latest window, what it collected, and why it did not wake.
type DeliveryBatchSummary struct {
	ID            string    `json:"id"`
	State         string    `json:"state"`
	WindowEndsAt  time.Time `json:"window_ends_at"`
	EventCount    int       `json:"event_count"`
	BlockedReason string    `json:"blocked_reason,omitempty"`
}
