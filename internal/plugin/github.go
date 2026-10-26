package plugin

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/arcadia/amg/internal/model"
)

var gitHubSchema = json.RawMessage(`{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "GitHubEvent",
  "type": "object",
  "properties": {
    "type": {
      "type": "string",
      "enum": [
        "pull_request.opened",
        "pull_request.closed",
        "pull_request.reopened",
        "pull_request.synchronize",
        "pull_request.review_requested",
        "pull_request.review_request_removed",
        "issues.opened",
        "issues.closed",
        "issues.reopened",
        "issues.assigned",
        "issues.unassigned",
        "issue_comment.created",
        "check_run.completed",
        "workflow_run.completed",
        "push",
        "ping"
      ],
      "description": "Normalized GitHub event type. A mention in an issue or pull request comment arrives as issue_comment.created, which is the platform's own delivery for @mentions."
    },
    "data": {
      "type": "object",
      "properties": {
        "action": {
          "type": ["string", "null"],
          "enum": ["opened", "closed", "reopened", "synchronize", "review_requested", "review_request_removed", "assigned", "unassigned", "created", "completed", null],
          "description": "Event action"
        },
        "repository": {
          "type": "object",
          "properties": {
            "full_name": { "type": "string", "description": "Repository full name (owner/repo)" },
            "name": { "type": "string", "description": "Repository name" },
            "owner": {
              "type": "object",
              "properties": {
                "login": { "type": "string", "description": "Repository owner username" }
              }
            }
          }
        },
        "pull_request": {
          "type": "object",
          "properties": {
            "number": { "type": "number", "description": "Pull Request number" },
            "title": { "type": "string", "description": "Pull Request title" },
            "state": {
              "type": "string",
              "enum": ["open", "closed"],
              "description": "Pull Request state"
            },
            "head": {
              "type": "object",
              "properties": {
                "sha": { "type": "string", "description": "PR head commit SHA" },
                "ref": { "type": ["string", "null"], "description": "PR head branch ref" }
              }
            },
            "base": {
              "type": "object",
              "properties": {
                "ref": { "type": "string", "description": "Target branch ref" }
              }
            },
            "user": {
              "type": "object",
              "properties": {
                "login": { "type": "string", "description": "Author username" }
              }
            }
          }
        },
        "issue": {
          "type": "object",
          "properties": {
            "number": { "type": "number", "description": "Issue number" },
            "title": { "type": "string", "description": "Issue title" },
            "state": {
              "type": "string",
              "enum": ["open", "closed"],
              "description": "Issue state"
            }
          }
        },
        "comment": {
          "type": "object",
          "properties": {
            "id": { "type": "number", "description": "Comment ID" },
            "body": { "type": ["string", "null"], "description": "Comment markdown body" },
            "user": {
              "type": "object",
              "properties": {
                "login": { "type": "string", "description": "Comment author login" }
              }
            }
          }
        },
        "check_run": {
          "type": "object",
          "properties": {
            "name": { "type": "string", "description": "Check run name" },
            "head_sha": { "type": "string", "description": "Commit SHA the check ran against" },
            "status": {
              "type": ["string", "null"],
              "enum": ["queued", "in_progress", "completed", null],
              "description": "Check status"
            },
            "conclusion": {
              "type": ["string", "null"],
              "enum": ["success", "failure", "neutral", "cancelled", "timed_out", "action_required", "skipped", null],
              "description": "Check conclusion (nullable)"
            }
          }
        },
        "workflow_run": {
          "type": "object",
          "properties": {
            "name": { "type": "string", "description": "Workflow name" },
            "head_sha": { "type": "string", "description": "Commit SHA the workflow ran against" },
            "conclusion": {
              "type": ["string", "null"],
              "enum": ["success", "failure", "neutral", "cancelled", "timed_out", "action_required", "stale", null],
              "description": "Workflow conclusion (nullable)"
            }
          }
        },
        "sender": {
          "type": "object",
          "properties": {
            "login": { "type": "string", "description": "Sender username" }
          }
        },
        "assignee": {
          "type": ["object", "null"],
          "properties": {
            "login": { "type": "string", "description": "Assignee username" }
          },
          "description": "User an issue or pull request was assigned to"
        },
        "requested_reviewer": {
          "type": ["object", "null"],
          "properties": {
            "login": { "type": "string", "description": "Requested reviewer username" }
          },
          "description": "User whose review was requested"
        },
        "ref": { "type": ["string", "null"], "description": "Git ref" },
        "after": { "type": ["string", "null"], "description": "Push head commit SHA" },
        "before": { "type": ["string", "null"], "description": "Push base commit SHA" }
      }
    }
  }
}`)

// BuildGitHubApp constructs and compiles the official GitHub app.
// Templates express exact event type plus repository/commit association; SHA
// fields are declared so conditions pinning an outdated commit remain writable.
func BuildGitHubApp() (*CompiledApp, error) {
	return CompileApp(model.App{
		ID:       "github",
		Name:     "GitHub",
		Icon:     "github.png",
		PluginID: "github",
		Enabled:  true,
		Delivery: model.AppDelivery{
			Modes:         []string{model.SubscriptionModeInSession, model.SubscriptionModeNewSession},
			DefaultMode:   model.SubscriptionModeInSession,
			DefaultNotify: false,
		},
		Credentials: []model.CredentialSpec{
			{
				Name: "webhook_secret",
				Env:  "GITHUB_WEBHOOK_SECRET",
				Help: "The secret configured on the GitHub webhook; the gateway verifies X-Hub-Signature-256 with it before an event is stored.",
			},
		},
		// The gateway inbound boundary executes this declaration on the raw body and
		// headers. No plugin process receives the signature or the secret, and the App
		// never marks its own source verified.
		Signature: &model.AppSignature{
			Header:   "X-Hub-Signature-256",
			Scheme:   model.AppSignatureSHA256,
			Secret:   "webhook_secret",
			Identity: []string{"X-GitHub-Event"},
		},
		Schema: gitHubSchema,
		Templates: []model.RuleTemplate{
			{
				ID:    "check_run_failed",
				Title: "CI check failed in repository",
				Parameters: []model.Field{
					{Path: "data.repository.full_name", Type: "string", Description: "Repository full name"},
				},
				Conditions: []model.Condition{
					{Path: "type", Op: "eq", Value: json.RawMessage(`"check_run.completed"`)},
					{Path: "data.check_run.conclusion", Op: "eq", Value: json.RawMessage(`"failure"`)},
					{Path: "data.repository.full_name", Op: "eq", Value: json.RawMessage(`"{{data.repository.full_name}}"`)},
				},
			},
			{
				ID:    "check_run_failed_at_sha",
				Title: "CI check failed for repository at commit",
				Parameters: []model.Field{
					{Path: "data.repository.full_name", Type: "string", Description: "Repository full name"},
					{Path: "data.check_run.head_sha", Type: "string", Description: "Commit SHA the check ran against"},
				},
				Conditions: []model.Condition{
					{Path: "type", Op: "eq", Value: json.RawMessage(`"check_run.completed"`)},
					{Path: "data.check_run.conclusion", Op: "eq", Value: json.RawMessage(`"failure"`)},
					{Path: "data.repository.full_name", Op: "eq", Value: json.RawMessage(`"{{data.repository.full_name}}"`)},
					{Path: "data.check_run.head_sha", Op: "eq", Value: json.RawMessage(`"{{data.check_run.head_sha}}"`)},
				},
			},
			{
				ID:    "workflow_run_failed",
				Title: "Workflow failed in repository",
				Parameters: []model.Field{
					{Path: "data.repository.full_name", Type: "string", Description: "Repository full name"},
				},
				Conditions: []model.Condition{
					{Path: "type", Op: "eq", Value: json.RawMessage(`"workflow_run.completed"`)},
					{Path: "data.workflow_run.conclusion", Op: "eq", Value: json.RawMessage(`"failure"`)},
					{Path: "data.repository.full_name", Op: "eq", Value: json.RawMessage(`"{{data.repository.full_name}}"`)},
				},
			},
			{
				ID:    "pull_request_opened",
				Title: "Pull request opened in repository",
				Parameters: []model.Field{
					{Path: "data.repository.full_name", Type: "string", Description: "Repository full name"},
				},
				Conditions: []model.Condition{
					{Path: "type", Op: "eq", Value: json.RawMessage(`"pull_request.opened"`)},
					{Path: "data.repository.full_name", Op: "eq", Value: json.RawMessage(`"{{data.repository.full_name}}"`)},
				},
			},
			{
				ID:    "issue_opened",
				Title: "Issue opened in repository",
				Parameters: []model.Field{
					{Path: "data.repository.full_name", Type: "string", Description: "Repository full name"},
				},
				Conditions: []model.Condition{
					{Path: "type", Op: "eq", Value: json.RawMessage(`"issues.opened"`)},
					{Path: "data.repository.full_name", Op: "eq", Value: json.RawMessage(`"{{data.repository.full_name}}"`)},
				},
			},
			{
				ID:    "pull_request_review_requested",
				Title: "Review requested on pull request in repository",
				Parameters: []model.Field{
					{Path: "data.repository.full_name", Type: "string", Description: "Repository full name"},
					{Path: "data.requested_reviewer.login", Type: "string", Description: "Requested reviewer username"},
				},
				Conditions: []model.Condition{
					{Path: "type", Op: "eq", Value: json.RawMessage(`"pull_request.review_requested"`)},
					{Path: "data.repository.full_name", Op: "eq", Value: json.RawMessage(`"{{data.repository.full_name}}"`)},
					{Path: "data.requested_reviewer.login", Op: "eq", Value: json.RawMessage(`"{{data.requested_reviewer.login}}"`)},
				},
			},
			{
				ID:    "issue_assigned",
				Title: "Issue assigned in repository",
				Parameters: []model.Field{
					{Path: "data.repository.full_name", Type: "string", Description: "Repository full name"},
					{Path: "data.assignee.login", Type: "string", Description: "Assignee username"},
				},
				Conditions: []model.Condition{
					{Path: "type", Op: "eq", Value: json.RawMessage(`"issues.assigned"`)},
					{Path: "data.repository.full_name", Op: "eq", Value: json.RawMessage(`"{{data.repository.full_name}}"`)},
					{Path: "data.assignee.login", Op: "eq", Value: json.RawMessage(`"{{data.assignee.login}}"`)},
				},
			},
		},
		TitleTemplate: "[GitHub] {{type}} in {{data.repository.full_name}}",
		BodyTemplate:  "{{data.pull_request.title}}",
	})
}

// GitHubApp returns the official GitHub App declaration.
func GitHubApp() model.App {
	compiled, err := BuildGitHubApp()
	if err != nil {
		return model.App{ID: "github", Name: "GitHub", PluginID: "github"}
	}
	return compiled.App
}

// RecognizeGitHub inspects incoming HTTP headers and body to identify GitHub webhook events.
func RecognizeGitHub(headers map[string]string, body json.RawMessage) (*model.Event, bool) {
	var ghEvent, ghDelivery string
	for k, v := range headers {
		switch strings.ToLower(k) {
		case "x-github-event":
			ghEvent = v
		case "x-github-delivery":
			ghDelivery = v
		}
	}
	if ghEvent == "" {
		return nil, false
	}

	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, false
	}

	action, _ := payload["action"].(string)
	eventType := ghEvent
	if action != "" {
		eventType = fmt.Sprintf("%s.%s", ghEvent, action)
	}

	now := time.Now().UTC()
	ev := &model.Event{
		AppID:      "github",
		Type:       eventType,
		DedupKey:   ghDelivery,
		OccurredAt: now,
		ReceivedAt: now,
		Data:       body,
		Source: model.Source{
			Platform: "github",
			Verified: false,
			Headers:  headers,
		},
	}

	normalized, err := NormalizeGitHub(*ev)
	if err != nil {
		return ev, true
	}
	return &normalized, true
}

// NormalizeGitHub fills in summary, dedup key, and merge key for GitHub events.
func NormalizeGitHub(ev model.Event) (model.Event, error) {
	ev.AppID = "github"
	var payload map[string]any
	if len(ev.Data) > 0 {
		_ = json.Unmarshal(ev.Data, &payload)
	}

	action, _ := payload["action"].(string)
	repoName := ""
	if repo, ok := payload["repository"].(map[string]any); ok {
		repoName, _ = repo["full_name"].(string)
	}

	var title, body, mergeKey string

	switch {
	case strings.HasPrefix(ev.Type, "pull_request"):
		pr, _ := payload["pull_request"].(map[string]any)
		prNum := 0
		if num, ok := pr["number"].(float64); ok {
			prNum = int(num)
		}
		prTitle, _ := pr["title"].(string)
		title = fmt.Sprintf("[GitHub] PR #%d %s in %s", prNum, strings.Title(action), repoName)
		body = prTitle
		mergeKey = fmt.Sprintf("github:pr:%s:%d", repoName, prNum)

	case strings.HasPrefix(ev.Type, "issue_comment"):
		issue, _ := payload["issue"].(map[string]any)
		issueNum := 0
		if num, ok := issue["number"].(float64); ok {
			issueNum = int(num)
		}
		comment, _ := payload["comment"].(map[string]any)
		commentBody, _ := comment["body"].(string)
		sender, _ := payload["sender"].(map[string]any)
		user, _ := sender["login"].(string)
		title = fmt.Sprintf("[GitHub] Comment on #%d by %s", issueNum, user)
		body = commentBody
		mergeKey = fmt.Sprintf("github:issue:%s:%d", repoName, issueNum)

	case strings.HasPrefix(ev.Type, "issues"):
		issue, _ := payload["issue"].(map[string]any)
		issueNum := 0
		if num, ok := issue["number"].(float64); ok {
			issueNum = int(num)
		}
		issueTitle, _ := issue["title"].(string)
		title = fmt.Sprintf("[GitHub] Issue #%d %s in %s", issueNum, strings.Title(action), repoName)
		body = issueTitle
		mergeKey = fmt.Sprintf("github:issue:%s:%d", repoName, issueNum)

	case strings.HasPrefix(ev.Type, "check_run"):
		checkRun, _ := payload["check_run"].(map[string]any)
		checkName, _ := checkRun["name"].(string)
		conclusion, _ := checkRun["conclusion"].(string)
		headSHA, _ := checkRun["head_sha"].(string)
		title = fmt.Sprintf("[GitHub] CI %s %s in %s", checkName, conclusion, repoName)
		body = fmt.Sprintf("Commit: %s, Conclusion: %s", shortSHA(headSHA), conclusion)
		mergeKey = fmt.Sprintf("github:check:%s:%s", repoName, checkName)

	case strings.HasPrefix(ev.Type, "workflow_run"):
		wfRun, _ := payload["workflow_run"].(map[string]any)
		wfName, _ := wfRun["name"].(string)
		conclusion, _ := wfRun["conclusion"].(string)
		headSHA, _ := wfRun["head_sha"].(string)
		title = fmt.Sprintf("[GitHub] Workflow %s %s", wfName, conclusion)
		body = fmt.Sprintf("Workflow %s finished with %s at %s in %s", wfName, conclusion, shortSHA(headSHA), repoName)
		mergeKey = fmt.Sprintf("github:workflow:%s:%s", repoName, wfName)

	case ev.Type == "push":
		ref, _ := payload["ref"].(string)
		after, _ := payload["after"].(string)
		title = fmt.Sprintf("[GitHub] Push to %s in %s", ref, repoName)
		body = fmt.Sprintf("Head commit %s", shortSHA(after))
		mergeKey = fmt.Sprintf("github:push:%s:%s", repoName, ref)

	default:
		title = fmt.Sprintf("[GitHub] %s in %s", ev.Type, repoName)
		body = string(ev.Data)
	}

	ev.Summary = model.Summary{
		Title: TruncateRunes(title, MaxTitleRunes),
		Body:  TruncateRunes(body, MaxBodyRunes),
	}
	if ev.MergeKey == "" {
		ev.MergeKey = mergeKey
	}
	if ev.DedupKey == "" {
		ev.DedupKey = fmt.Sprintf("github:%s:%s:%d", ev.Type, repoName, time.Now().UnixNano())
	}
	return ev, nil
}

func shortSHA(sha string) string {
	if len(sha) > 7 {
		return sha[:7]
	}
	return sha
}
