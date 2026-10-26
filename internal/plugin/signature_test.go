package plugin

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/arcadia/amg/internal/model"
)

var signatureTestSchema = json.RawMessage(`{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","properties":{"type":{"type":"string","enum":["x.y"]}}}`)

func signatureTestDelivery() model.AppDelivery {
	return model.AppDelivery{Modes: []string{model.SubscriptionModeInSession}, DefaultMode: model.SubscriptionModeInSession}
}

func signatureTestApp(sig *model.AppSignature, creds []model.CredentialSpec, settings []model.SettingSpec) model.App {
	return model.App{
		ID:          "sigtest",
		Name:        "Signature Test",
		PluginID:    "sigtest",
		Enabled:     true,
		Delivery:    signatureTestDelivery(),
		Schema:      signatureTestSchema,
		Signature:   sig,
		Credentials: creds,
		Settings:    settings,
	}
}

// TestBuiltinAppsDeclareInboundSignatureRules pins the two official declarations the
// gateway executes: GitHub's prefixed sha256 over X-Hub-Signature-256 and Linear's
// bare hex over Linear-Signature, each reading a credential the App itself declares.
func TestBuiltinAppsDeclareInboundSignatureRules(t *testing.T) {
	gh, err := BuildGitHubApp()
	if err != nil {
		t.Fatalf("compile github app: %v", err)
	}
	if gh.App.Signature == nil {
		t.Fatal("the GitHub app must declare an inbound signature rule")
	}
	if gh.App.Signature.Header != "X-Hub-Signature-256" || gh.App.Signature.Scheme != model.AppSignatureSHA256 {
		t.Fatalf("github signature declaration = %+v", *gh.App.Signature)
	}
	if !containsString(gh.App.Signature.Identity, "X-GitHub-Event") {
		t.Fatalf("github identity headers = %v", gh.App.Signature.Identity)
	}
	if decl, ok := gh.App.VaultDeclaration(gh.App.Signature.Secret); !ok || decl.Kind != model.VaultKindCredential {
		t.Fatalf("the signing secret must be a declared credential, got %+v (declared=%v)", decl, ok)
	}
	for _, want := range []string{"pull_request.review_requested", "pull_request.review_request_removed", "issues.assigned", "issues.unassigned", "issue_comment.created"} {
		if !containsString(gh.App.EventTypes, want) {
			t.Fatalf("github event types missing %q: %v", want, gh.App.EventTypes)
		}
	}

	ln, err := BuildLinearApp()
	if err != nil {
		t.Fatalf("compile linear app: %v", err)
	}
	if ln.App.Signature == nil {
		t.Fatal("the Linear app must declare an inbound signature rule")
	}
	if ln.App.Signature.Header != "Linear-Signature" || ln.App.Signature.Scheme != model.AppSignatureSHA256Hex {
		t.Fatalf("linear signature declaration = %+v", *ln.App.Signature)
	}
	if !containsString(ln.App.Signature.Identity, "Linear-Event") {
		t.Fatalf("linear identity headers = %v", ln.App.Signature.Identity)
	}
	if decl, ok := ln.App.VaultDeclaration(ln.App.Signature.Secret); !ok || decl.Kind != model.VaultKindCredential {
		t.Fatalf("the signing secret must be a declared credential, got %+v (declared=%v)", decl, ok)
	}
}

// TestSignatureDeclarationIsRefusedWhenNotExecutable covers declarations the gateway
// cannot execute faithfully: an unknown scheme, a header it cannot read, and a secret
// the App never declared (or declared as a non-secret setting).
func TestSignatureDeclarationIsRefusedWhenNotExecutable(t *testing.T) {
	credential := []model.CredentialSpec{{Name: "webhook_secret", Env: "TEST_WEBHOOK_SECRET"}}
	setting := []model.SettingSpec{{Name: "webhook_secret", Env: "TEST_WEBHOOK_SECRET"}}

	cases := []struct {
		name string
		app  model.App
		want string
	}{
		{
			name: "unsupported scheme",
			app: signatureTestApp(&model.AppSignature{
				Header: "X-Signature", Scheme: "ed25519", Secret: "webhook_secret",
			}, credential, nil),
			want: "unsupported",
		},
		{
			name: "empty header",
			app: signatureTestApp(&model.AppSignature{
				Header: " ", Scheme: model.AppSignatureSHA256, Secret: "webhook_secret",
			}, credential, nil),
			want: "signature.header",
		},
		{
			name: "undeclared secret",
			app: signatureTestApp(&model.AppSignature{
				Header: "X-Signature", Scheme: model.AppSignatureSHA256, Secret: "missing_secret",
			}, credential, nil),
			want: "not declared",
		},
		{
			name: "secret declared as a setting",
			app: signatureTestApp(&model.AppSignature{
				Header: "X-Signature", Scheme: model.AppSignatureSHA256, Secret: "webhook_secret",
			}, nil, setting),
			want: "must be a credential",
		},
		{
			name: "empty identity header",
			app: signatureTestApp(&model.AppSignature{
				Header: "X-Signature", Scheme: model.AppSignatureSHA256, Secret: "webhook_secret", Identity: []string{""},
			}, credential, nil),
			want: "signature.identity",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := CompileApp(tc.app)
			if err == nil {
				t.Fatalf("a declaration the gateway cannot execute must be refused")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q must name %q", err, tc.want)
			}
		})
	}

	if _, err := CompileApp(signatureTestApp(&model.AppSignature{
		Header: "X-Signature", Scheme: model.AppSignatureSHA1, Secret: "webhook_secret", Identity: []string{"X-Source"},
	}, credential, nil)); err != nil {
		t.Fatalf("a complete declaration must compile, got %v", err)
	}
}
