package outbox

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

// FlushOptions bounds one explicit flush run. Limit 0 processes every eligible
// entry; a positive limit is the caller's own cap, because there is no daemon
// that would retry on its own.
type FlushOptions struct {
	Limit int
}

// ItemResult is one entry's outcome inside a flush report.
type ItemResult struct {
	ID          string `json:"id"`
	OperationID string `json:"operation_id"`
	State       State  `json:"state"`
	EventID     string `json:"event_id,omitempty"`
	Gap         bool   `json:"gap,omitempty"`
	Error       string `json:"last_error,omitempty"`
}

// FlushReport is the whole run's outcome. Stopped names the failure that ended
// the run early (a gateway that cannot be reached, or a queue that cannot be
// written); entries after it keep their previous state.
type FlushReport struct {
	Processed int          `json:"processed"`
	Confirmed int          `json:"confirmed"`
	Failure   int          `json:"failure"`
	Unknown   int          `json:"unknown"`
	Gap       int          `json:"gap"`
	Results   []ItemResult `json:"results"`
	Stopped   string       `json:"stopped,omitempty"`
}

// Flush delivers every pending or unknown entry, oldest first, and reports each
// outcome. It is the only delivery path: nothing here runs in the background, and
// a terminal failure is left exactly as it was until the user acts on it.
//
// Per entry the order is fixed and crash-safe:
//
//  1. Ask Core for the operation receipt. The queue is never trusted alone: an
//     earlier attempt may have been admitted with its response lost.
//  2. If Core holds the operation, confirm it without sending again. An identity
//     that resolves to more than one admitted event is an explicit conflict, not
//     a confirmation: the entry's content cannot be proven under it.
//  3. If nothing is held and the entry was never attempted, it is still eligible
//     for its first send no matter how old it is; age alone never turns a queued
//     send into a gap.
//  4. If nothing is held and the entry was attempted outside the gateway's
//     retention window, the outcome can no longer be verified: report the gap and
//     leave it unknown instead of resending blindly.
//  5. Otherwise record the attempt durably first, then send the same operation.
//     A rejection is terminal and visible; a transport failure leaves the entry
//     unknown and stops the run, because the next entry would fail the same way.
func Flush(ctx context.Context, store *Store, gateway Gateway, opts FlushOptions) (FlushReport, error) {
	entries, err := store.Entries(ctx)
	if err != nil {
		return FlushReport{}, err
	}
	report := FlushReport{Results: []ItemResult{}}
	for _, entry := range entries {
		if opts.Limit > 0 && report.Processed >= opts.Limit {
			break
		}
		if entry.State != StatePending && entry.State != StateUnknown {
			continue
		}
		report.Processed++
		item, stop := flushEntry(ctx, store, gateway, entry)
		report.Results = append(report.Results, item)
		switch item.State {
		case StateConfirmed:
			report.Confirmed++
		case StateFailure:
			report.Failure++
		case StateUnknown:
			report.Unknown++
		}
		if item.Gap {
			report.Gap++
		}
		if stop != "" {
			report.Stopped = stop
			break
		}
	}
	return report, nil
}

// flushEntry runs the receipt-gated attempt for one entry.
func flushEntry(ctx context.Context, store *Store, gateway Gateway, entry Entry) (ItemResult, string) {
	receipt, err := gateway.Receipt(ctx, entry.SessionID, entry.OperationID)
	if err != nil {
		if rejection, ok := Classify(err); ok {
			// The receipt request itself was refused: the queue's own caller
			// identity is unusable, so nothing about this entry can be proven.
			item, uerr := recordFailure(ctx, store, entry, rejection.Error())
			if uerr != nil {
				return unknownItem(entry, uerr), "cannot write the queue: " + uerr.Error()
			}
			return item, "receipt refused: " + rejection.Error()
		}
		return unknownItem(entry, err), "gateway unreachable: " + err.Error()
	}

	if receipt.Found {
		if receipt.Matches > 1 {
			item, uerr := recordFailure(ctx, store, entry,
				fmt.Sprintf("operation identity resolves to %d admitted events; content cannot be proven, refusing to confirm", receipt.Matches))
			if uerr != nil {
				return unknownItem(entry, uerr), "cannot write the queue: " + uerr.Error()
			}
			return item, ""
		}
		updated, uerr := store.Update(ctx, entry.ID, func(e *Entry) error {
			e.State = StateConfirmed
			e.ConfirmedEventID = receipt.EventID
			e.LastError = ""
			return nil
		})
		if uerr != nil {
			return unknownItem(entry, uerr), "cannot write the queue: " + uerr.Error()
		}
		return confirmedItem(updated), ""
	}

	if entry.FirstAttemptAt != nil && receipt.RetentionSeconds > 0 {
		retention := time.Duration(receipt.RetentionSeconds) * time.Second
		if time.Since(*entry.FirstAttemptAt) > retention {
			message := fmt.Sprintf("gap: the first attempt at %s is outside the gateway's %s retention window; Core can no longer verify it and it was not resent",
				entry.FirstAttemptAt.UTC().Format(time.RFC3339), retention)
			updated, uerr := store.Update(ctx, entry.ID, func(e *Entry) error {
				e.State = StateUnknown
				e.LastError = trimDiagnostic(message)
				return nil
			})
			if uerr != nil {
				return unknownItem(entry, uerr), "cannot write the queue: " + uerr.Error()
			}
			item := unknownItem(updated, nil)
			item.Gap = true
			return item, ""
		}
	}

	// Record the attempt before touching the network: a crash between these two
	// steps must leave an entry that the next flush asks Core about instead of
	// resending blind.
	attemptedAt := time.Now().UTC()
	if _, uerr := store.Update(ctx, entry.ID, func(e *Entry) error {
		e.State = StateUnknown
		if e.FirstAttemptAt == nil {
			e.FirstAttemptAt = &attemptedAt
		}
		e.LastError = ""
		return nil
	}); uerr != nil {
		return unknownItem(entry, uerr), "cannot write the queue: " + uerr.Error()
	}

	outcome, serr := gateway.Send(ctx, entry.SessionID, entry.OperationID, json.RawMessage(entry.Payload))
	if serr != nil {
		if rejection, ok := Classify(serr); ok {
			item, uerr := recordFailure(ctx, store, entry, rejection.Error())
			if uerr != nil {
				return unknownItem(entry, uerr), "cannot write the queue: " + uerr.Error()
			}
			return item, ""
		}
		updated, uerr := store.Update(ctx, entry.ID, func(e *Entry) error {
			e.State = StateUnknown
			e.LastError = trimDiagnostic(serr.Error())
			return nil
		})
		if uerr != nil {
			return unknownItem(entry, uerr), "cannot write the queue: " + uerr.Error()
		}
		return unknownItem(updated, serr), "gateway unreachable: " + serr.Error()
	}

	updated, uerr := store.Update(ctx, entry.ID, func(e *Entry) error {
		e.State = StateConfirmed
		e.ConfirmedEventID = outcome.EventID
		e.LastError = ""
		return nil
	})
	if uerr != nil {
		// Core admitted the event but the local confirmation could not be
		// written; the next flush reads the receipt and confirms without
		// sending again.
		return unknownItem(entry, uerr), "cannot write the queue: " + uerr.Error()
	}
	return confirmedItem(updated), ""
}

func recordFailure(ctx context.Context, store *Store, entry Entry, message string) (ItemResult, error) {
	updated, err := store.Update(ctx, entry.ID, func(e *Entry) error {
		e.State = StateFailure
		e.LastError = trimDiagnostic(message)
		return nil
	})
	if err != nil {
		return ItemResult{}, err
	}
	return ItemResult{
		ID:          updated.ID,
		OperationID: updated.OperationID,
		State:       updated.State,
		Error:       updated.LastError,
	}, nil
}

func confirmedItem(entry Entry) ItemResult {
	return ItemResult{
		ID:          entry.ID,
		OperationID: entry.OperationID,
		State:       entry.State,
		EventID:     entry.ConfirmedEventID,
	}
}

func unknownItem(entry Entry, cause error) ItemResult {
	item := ItemResult{
		ID:          entry.ID,
		OperationID: entry.OperationID,
		State:       StateUnknown,
		Error:       entry.LastError,
	}
	if cause != nil {
		item.Error = cause.Error()
	}
	return item
}
