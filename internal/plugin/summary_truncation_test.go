package plugin

import (
	"strings"
	"testing"
)

func TestLimitSummaryMarksOnlyCutSummaries(t *testing.T) {
	complete := LimitSummary("short title", "short body")
	if complete.Truncated {
		t.Fatalf("a summary within limits must not be marked truncated: %+v", complete)
	}
	longBody := LimitSummary("title", strings.Repeat("长", MaxBodyRunes+1))
	if !longBody.Truncated || len([]rune(longBody.Body)) != MaxBodyRunes {
		t.Fatalf("a cut body must be marked truncated at the limit: %+v", longBody)
	}
	longTitle := LimitSummary(strings.Repeat("t", MaxTitleRunes+1), "body")
	if !longTitle.Truncated {
		t.Fatalf("a cut title must be marked truncated: %+v", longTitle)
	}
	exact := LimitSummary(strings.Repeat("t", MaxTitleRunes), strings.Repeat("b", MaxBodyRunes))
	if exact.Truncated {
		t.Fatalf("a summary exactly at the limits is complete: %+v", exact)
	}
}
