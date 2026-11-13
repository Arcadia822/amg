package plugin

import (
	"strings"
	"unicode/utf8"

	"github.com/arcadia/amg/pkg/model"
)

const (
	MaxTitleRunes = 40
	MaxBodyRunes  = 120
)

// TruncateRunes truncates a string to at most maxRunes Unicode runes.
func TruncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	if utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	runes := []rune(s)
	return string(runes[:maxRunes])
}

// LimitSummary applies the strict title (40 runes) and body (120 runes) limits
// and marks the summary Truncated when either limit cut content.
func LimitSummary(title, body string) model.Summary {
	limitedTitle := TruncateRunes(title, MaxTitleRunes)
	limitedBody := TruncateRunes(body, MaxBodyRunes)
	return model.Summary{
		Title:     limitedTitle,
		Body:      limitedBody,
		Truncated: limitedTitle != title || limitedBody != body,
	}
}

// RenderSummary formats title and body templates with given key-value pairs,
// applying the LimitSummary limits.
func RenderSummary(titleTmpl, bodyTmpl string, vars map[string]string) model.Summary {
	return LimitSummary(renderVars(titleTmpl, vars), renderVars(bodyTmpl, vars))
}

func renderVars(tmpl string, vars map[string]string) string {
	if tmpl == "" {
		return ""
	}
	res := tmpl
	for k, v := range vars {
		placeholder := "{{" + k + "}}"
		res = strings.ReplaceAll(res, placeholder, v)
		dotPlaceholder := "{{." + k + "}}"
		res = strings.ReplaceAll(res, dotPlaceholder, v)
	}
	return res
}
