package main

import "testing"

func TestMessageSummaryMarksPlaceholderAsTruncated(t *testing.T) {
	text := messageSummary("message.received", larkData{Sender: "ou_x", ChatID: "oc_y", MessageType: "text", Text: "完整原文"})
	if text.Truncated || text.Body != "完整原文" {
		t.Fatalf("a text message summary carries the whole text and is complete: %+v", text)
	}
	image := messageSummary("message.received", larkData{Sender: "ou_x", ChatID: "oc_y", MessageType: "image"})
	if !image.Truncated || image.Body != "(image 消息)" {
		t.Fatalf("a non-text placeholder must be marked truncated: %+v", image)
	}
}
