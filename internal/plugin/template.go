package plugin

import (
	"strings"
	"unicode/utf8"

	"github.com/arcadia/amg/internal/model"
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

// RenderSummary formats title and body templates with given key-value pairs,
// applying strict title (40 runes) and body (120 runes) truncation limits.
func RenderSummary(titleTmpl, bodyTmpl string, vars map[string]string) model.Summary {
	title := renderVars(titleTmpl, vars)
	body := renderVars(bodyTmpl, vars)

	return model.Summary{
		Title: TruncateRunes(title, MaxTitleRunes),
		Body:  TruncateRunes(body, MaxBodyRunes),
	}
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
