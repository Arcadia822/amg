package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/arcadia/amg/internal/larksetup"
	"github.com/arcadia/amg/pkg/model"
)

const larkApp = "lark"

// larkUsage documents the one-command setup path for the Feishu channel app.
const larkUsage = `lark setup [--template NAME] [--no-wait] [--device-code CODE] [--json] [--replace]
           [--owner-open-id OU_ID] [--url URL] [--plugin-path PATH]
           [--accounts-url URL] [--openapi-url URL]

Creates a Feishu self-built app from a platform template, verifies the returned
credentials, stores them in the lark vault, and enables the lark plugin.

  --template NAME       Platform template (archetype) to pre-fill (default PersonalAgent)
  --no-wait             Print the confirmation link and device code, then exit
  --device-code CODE    Continue polling a registration started with --no-wait
  --json                Emit one machine-readable document (never the App Secret)
  --replace             Overwrite an existing lark/app_id instead of refusing
  --owner-open-id ID    Also store lark/owner_open_id (the human whose DM hosts threads)
  --url URL             Gateway URL (default AMG_URL or http://127.0.0.1:17890)
  --plugin-path PATH    Manifest path used when the plugin is not installed yet
  --accounts-url URL    Accounts host override (default https://accounts.feishu.cn)
  --openapi-url URL     Open platform host override (default https://open.feishu.cn)

The App Secret is only ever written to the vault. It is never printed, logged,
passed as an argument, or placed in a URL.`

// runLark dispatches the lark command family.
func runLark(args []string) error {
	if len(args) == 0 || args[0] == "help" || args[0] == "--help" {
		fmt.Println(larkUsage)
		return nil
	}
	switch args[0] {
	case "setup":
		return runLarkSetup(args[1:])
	default:
		return fmt.Errorf("unknown lark command %q\n%s", args[0], larkUsage)
	}
}

// larkGateway is the small management surface setup needs. Every request goes
// through --url, so the same flow works against a local gateway or a Hub.
type larkGateway struct {
	baseURL string
	http    *http.Client
}

func newLarkGateway(rawURL string) (*larkGateway, error) {
	normalized, err := normalizeGatewayURL(rawURL)
	if err != nil {
		return nil, err
	}
	return &larkGateway{baseURL: normalized, http: &http.Client{Timeout: 30 * time.Second}}, nil
}

func (g *larkGateway) call(method, path string, body any) ([]byte, error) {
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("encode request for %s: %w", path, err)
		}
		reader = bytes.NewReader(encoded)
	}
	req, err := http.NewRequest(method, strings.TrimRight(g.baseURL, "/")+path, reader)
	if err != nil {
		return nil, fmt.Errorf("build request for %s: %w", path, err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := g.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%s %s: %w", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	out, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, fmt.Errorf("%s %s: read answer: %w", method, path, err)
	}
	if resp.StatusCode >= 300 {
		// Vault answers are metadata only, so an error body cannot contain the
		// value that was written.
		return nil, fmt.Errorf("%s %s: HTTP %d: %s", method, path, resp.StatusCode, strings.TrimSpace(string(out)))
	}
	return out, nil
}

func (g *larkGateway) vault() ([]model.VaultDeclaration, error) {
	out, err := g.call(http.MethodGet, "/api/v1/apps/"+pathEscape(larkApp)+"/vault", nil)
	if err != nil {
		return nil, err
	}
	var declarations []model.VaultDeclaration
	if err := json.Unmarshal(out, &declarations); err != nil {
		return nil, fmt.Errorf("decode lark vault declarations: %w", err)
	}
	return declarations, nil
}

func (g *larkGateway) putVault(name, value string, rev uint64) (model.VaultDeclaration, error) {
	out, err := g.call(http.MethodPut, "/api/v1/apps/"+pathEscape(larkApp)+"/vault/"+pathEscape(name), map[string]any{
		"value": value,
		"rev":   rev,
	})
	if err != nil {
		return model.VaultDeclaration{}, err
	}
	var declaration model.VaultDeclaration
	if err := json.Unmarshal(out, &declaration); err != nil {
		return model.VaultDeclaration{}, fmt.Errorf("decode lark/%s write answer: %w", name, err)
	}
	return declaration, nil
}

func (g *larkGateway) revokeVault(name string, rev uint64) error {
	_, err := g.call(http.MethodDelete, "/api/v1/apps/"+pathEscape(larkApp)+"/vault/"+pathEscape(name), map[string]any{"rev": rev})
	return err
}

func (g *larkGateway) plugins() ([]model.PluginInfo, error) {
	out, err := g.call(http.MethodGet, "/api/v1/plugins", nil)
	if err != nil {
		return nil, err
	}
	var plugins []model.PluginInfo
	if err := json.Unmarshal(out, &plugins); err != nil {
		return nil, fmt.Errorf("decode plugin list: %w", err)
	}
	return plugins, nil
}

func (g *larkGateway) installPlugin(path string) error {
	_, err := g.call(http.MethodPost, "/api/v1/plugins", map[string]string{"path": path})
	return err
}

func (g *larkGateway) setPluginEnabled(enabled bool) error {
	_, err := g.call(http.MethodPut, "/api/v1/plugins/"+pathEscape(larkApp)+"/enabled", map[string]bool{"enabled": enabled})
	return err
}

type larkVaultWrite struct {
	Name string `json:"name"`
	Rev  uint64 `json:"rev"`
}

type larkPluginState struct {
	Installed bool   `json:"installed"`
	Enabled   bool   `json:"enabled"`
	Note      string `json:"note,omitempty"`
}

// larkSetupOutput is one invocation's machine-readable result. It deliberately
// has no field that could hold the App Secret.
type larkSetupOutput struct {
	Status                  string           `json:"status"`
	Template                string           `json:"template,omitempty"`
	DeviceCode              string           `json:"device_code,omitempty"`
	UserCode                string           `json:"user_code,omitempty"`
	VerificationURI         string           `json:"verification_uri,omitempty"`
	VerificationURIComplete string           `json:"verification_uri_complete,omitempty"`
	ExpiresIn               int              `json:"expires_in,omitempty"`
	Interval                int              `json:"interval,omitempty"`
	AppID                   string           `json:"app_id,omitempty"`
	BotOpenID               string           `json:"bot_open_id,omitempty"`
	OwnerOpenID             string           `json:"owner_open_id,omitempty"`
	Vault                   []larkVaultWrite `json:"vault,omitempty"`
	Plugin                  *larkPluginState `json:"plugin,omitempty"`
	NextSteps               []string         `json:"next_steps,omitempty"`
}

type larkSetupRun struct {
	gateway    *larkGateway
	gatewayURL string
	asJSON     bool
}

func runLarkSetup(args []string) error {
	gatewayURL := os.Getenv("AMG_URL")
	if gatewayURL == "" {
		gatewayURL = "http://127.0.0.1:17890"
	}
	template := "PersonalAgent"
	pluginPath := "examples/plugins/channels/lark"
	accountsURL := larksetup.DefaultAccountsURL
	openAPIURL := larksetup.DefaultOpenAPIURL
	var noWait, asJSON, replace bool
	var deviceCode, ownerOpenID string

	f := flag.NewFlagSet("lark setup", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	f.StringVar(&gatewayURL, "url", gatewayURL, "Gateway URL")
	f.StringVar(&template, "template", template, "Platform template (archetype)")
	f.BoolVar(&noWait, "no-wait", false, "Print the link and device code, then exit")
	f.StringVar(&deviceCode, "device-code", "", "Continue polling a registration started with --no-wait")
	f.BoolVar(&asJSON, "json", false, "Emit a machine-readable result")
	f.BoolVar(&replace, "replace", false, "Overwrite an existing lark/app_id")
	f.StringVar(&ownerOpenID, "owner-open-id", "", "Also store lark/owner_open_id")
	f.StringVar(&pluginPath, "plugin-path", pluginPath, "lark plugin manifest path used when not installed")
	f.StringVar(&accountsURL, "accounts-url", accountsURL, "Feishu accounts host")
	f.StringVar(&openAPIURL, "openapi-url", openAPIURL, "Feishu open platform host")
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) > 0 {
		return errors.New("unexpected arguments\n" + larkUsage)
	}
	if noWait && deviceCode != "" {
		return errors.New("--no-wait starts a registration and --device-code continues one; use one of them")
	}
	template = strings.TrimSpace(template)
	if deviceCode == "" && template == "" {
		return errors.New("--template cannot be empty: the platform needs an archetype to pre-fill the app")
	}
	ownerOpenID = strings.TrimSpace(ownerOpenID)
	if ownerOpenID != "" && !strings.HasPrefix(ownerOpenID, "ou_") {
		return fmt.Errorf("--owner-open-id %q is not a Feishu open_id (expected an ou_ value)", ownerOpenID)
	}

	gateway, err := newLarkGateway(gatewayURL)
	if err != nil {
		return err
	}
	run := &larkSetupRun{gateway: gateway, gatewayURL: gateway.baseURL, asJSON: asJSON}

	// Reading the installed plugin first keeps --no-wait free of gateway side
	// effects: it may print a link even when the plugin is not installed yet, and
	// the continuation run installs it before it can write credentials.
	pluginState, err := run.currentPlugin()
	if err != nil {
		return err
	}
	var declarations []model.VaultDeclaration
	if !pluginState.Installed && !noWait {
		// The plugin must be installed before the vault accepts a write: a value
		// is only stored for a name its App manifest declares. Installing first
		// also makes the idempotency check read the declarations the installed
		// manifest actually has, instead of guessing from a previous version.
		pluginState, err = run.ensurePlugin(pluginPath)
		if err != nil {
			return err
		}
	}
	if pluginState.Installed {
		declarations, err = gateway.vault()
		if err != nil {
			return fmt.Errorf("read lark vault: %w", err)
		}
		if existingAppID(declarations) && !replace {
			return errors.New("lark/app_id already has a stored value: refusing to create a second app. Re-run with --replace to overwrite the App ID and secret (the old app itself is not deleted)")
		}
	}

	httpClient := &http.Client{Timeout: 30 * time.Second}
	registration := larksetup.NewRegistrationClient(httpClient)
	registration.AccountsURL = accountsURL

	var begin larksetup.BeginResult
	interval, expiresIn := time.Duration(0), time.Duration(0)
	if deviceCode == "" {
		begin, err = registration.Begin(context.Background(), template)
		if err != nil {
			return fmt.Errorf("start app registration: %w", err)
		}
		deviceCode = begin.DeviceCode
		interval = time.Duration(begin.Interval) * time.Second
		expiresIn = time.Duration(begin.ExpiresIn) * time.Second

		if noWait {
			return run.emitPending(template, begin)
		}
		if !asJSON {
			fmt.Printf("Open this link in Feishu to create the app:\n  %s\n\nConfirmation code: %s\n", begin.VerificationURIComplete, begin.UserCode)
			fmt.Printf("Waiting for confirmation (link expires in %ds, polling every %ds)...\n", begin.ExpiresIn, begin.Interval)
		}
	} else if !asJSON {
		fmt.Println("Resuming registration polling with the supplied device code...")
	}

	credentials, err := registration.Wait(context.Background(), deviceCode, interval, expiresIn, func(status larksetup.PollStatus, next time.Duration) {
		if status == larksetup.PollSlowDown && !asJSON {
			fmt.Fprintf(os.Stderr, "The platform asked this client to slow down; next poll in %s.\n", next)
		}
	})
	if err != nil {
		var registrationErr *larksetup.RegistrationError
		if errors.As(err, &registrationErr) {
			switch registrationErr.Code {
			case "access_denied":
				return fmt.Errorf("the confirmation was denied in Feishu; run setup again and confirm the page: %w", err)
			case "expired_token":
				return fmt.Errorf("the confirmation link expired before it was approved; run setup again to get a new link: %w", err)
			}
		}
		return fmt.Errorf("wait for app registration: %w", err)
	}

	// The one-time secret exists only in memory until the vault write. Prove the
	// credentials work first: if the platform rejects them, nothing is stored and
	// the operator is told exactly which app to clean up.
	botOpenID, err := larksetup.ResolveBotOpenID(context.Background(), httpClient, openAPIURL, credentials.AppID, credentials.AppSecret)
	if err != nil {
		return fmt.Errorf("app %s was created, but its credentials could not be verified, so nothing was written to the vault: %w\nDelete that app in the Feishu console, then run setup again. No secret was printed or stored.", credentials.AppID, err)
	}

	writes, err := run.storeCredentials(declarations, credentials.AppID, credentials.AppSecret, botOpenID, ownerOpenID)
	if err != nil {
		return err
	}

	if err := gateway.setPluginEnabled(true); err != nil {
		return fmt.Errorf("credentials are stored (already written: %s), but enabling the lark plugin failed: %w\nretry: amg plugin enable lark --url %s", writtenNames(writes), err, gateway.baseURL)
	}
	pluginState.Enabled = true

	return run.emitConfigured(template, credentials, botOpenID, ownerOpenID, writes, pluginState)
}

// currentPlugin reports what the registry currently knows about the lark plugin.
func (r *larkSetupRun) currentPlugin() (larkPluginState, error) {
	plugins, err := r.gateway.plugins()
	if err != nil {
		return larkPluginState{}, fmt.Errorf("read gateway plugins: %w", err)
	}
	if plugin := findPlugin(plugins, larkApp); plugin != nil {
		return larkPluginState{Installed: true, Enabled: plugin.Enabled, Note: plugin.Error}, nil
	}
	return larkPluginState{}, nil
}

// ensurePlugin installs the lark plugin when the gateway does not know it yet.
// Installation can report a start failure because the required App Secret does
// not exist at that moment; the declaration is committed before the start, so
// the registry is asked again instead of trusting the error text alone.
func (r *larkSetupRun) ensurePlugin(pluginPath string) (larkPluginState, error) {
	state, err := r.currentPlugin()
	if err != nil {
		return state, err
	}
	if state.Installed {
		return state, nil
	}

	// Both a manifest file and a manifest directory are accepted by the
	// gateway; only "does this path exist at all" matters here.
	if _, statErr := os.Stat(pluginPath); statErr != nil {
		return larkPluginState{}, fmt.Errorf("the lark plugin is not installed and %q does not exist: run setup from the AMG source tree or pass --plugin-path PATH", pluginPath)
	}

	installErr := r.gateway.installPlugin(pluginPath)
	plugins, listErr := r.gateway.plugins()
	if listErr == nil {
		if plugin := findPlugin(plugins, larkApp); plugin != nil {
			note := "installed"
			if installErr != nil {
				note = "installed; its process starts once credentials are stored"
			}
			return larkPluginState{Installed: true, Enabled: plugin.Enabled, Note: note}, nil
		}
	}
	if installErr == nil {
		installErr = errors.New("the gateway did not report the plugin after install")
	}
	return larkPluginState{}, fmt.Errorf("install the lark plugin from %s: %w", pluginPath, installErr)
}

func findPlugin(plugins []model.PluginInfo, id string) *model.PluginInfo {
	for i := range plugins {
		if plugins[i].ID == id {
			return &plugins[i]
		}
	}
	return nil
}

func existingAppID(declarations []model.VaultDeclaration) bool {
	for _, declaration := range declarations {
		if declaration.Name == "app_id" && declaration.Present {
			return true
		}
	}
	return false
}

func declarationRev(declarations []model.VaultDeclaration, name string) (uint64, bool, bool) {
	for _, declaration := range declarations {
		if declaration.Name != name {
			continue
		}
		if declaration.Present {
			return declaration.Rev, true, true
		}
		// A revoked value leaves a tombstone revision; a re-save is the only way
		// back and it must compare-and-set against that revision.
		return declaration.TombstoneRev, false, true
	}
	return 0, false, false
}

// storeCredentials writes the complete credential pair and the optional
// identity settings. It never prints a value and never returns one in an error.
func (r *larkSetupRun) storeCredentials(declarations []model.VaultDeclaration, appID, appSecret, botOpenID, ownerOpenID string) ([]larkVaultWrite, error) {
	secretRev, secretPresent, ok := declarationRev(declarations, "app_secret")
	if !ok {
		return nil, errors.New("the installed lark plugin does not declare lark/app_secret: install a plugin version that declares the credential before running setup")
	}
	appIDRev, _, ok := declarationRev(declarations, "app_id")
	if !ok {
		return nil, errors.New("the installed lark plugin does not declare lark/app_id: install a plugin version that declares the setting before running setup")
	}

	writes := make([]larkVaultWrite, 0, 3)
	secretWrite, err := r.gateway.putVault("app_secret", appSecret, secretRev)
	if err != nil {
		return nil, fmt.Errorf("store lark/app_secret: %w\nNo credential was stored; the app %s exists only in the Feishu console.", err, appID)
	}
	writes = append(writes, larkVaultWrite{Name: "app_secret", Rev: secretWrite.Rev})

	appIDWrite, err := r.gateway.putVault("app_id", appID, appIDRev)
	if err != nil {
		if !secretPresent {
			// The secret was created by this run; remove it so the vault is not
			// left with a credential that belongs to no stored App ID.
			_ = r.gateway.revokeVault("app_secret", secretWrite.Rev)
			return nil, fmt.Errorf("store lark/app_id: %w\nlark/app_secret was rolled back; no credential remains. The app %s exists only in the Feishu console.", err, appID)
		}
		return nil, fmt.Errorf("store lark/app_id: %w\nlark/app_secret was updated but lark/app_id was not, so the stored pair is inconsistent. Delete app %s in the Feishu console and run setup --replace again.", err, appID)
	}
	writes = append(writes, larkVaultWrite{Name: "app_id", Rev: appIDWrite.Rev})

	botRev, _, _ := declarationRev(declarations, "bot_open_id")
	botWrite, err := r.gateway.putVault("bot_open_id", botOpenID, botRev)
	if err != nil {
		return nil, fmt.Errorf("lark/bot_open_id was not stored (already written: %s): %w\nretry: printf '%%s' '%s' | amg vault put lark bot_open_id --url %s", writtenNames(writes), err, botOpenID, r.gatewayURL)
	}
	writes = append(writes, larkVaultWrite{Name: "bot_open_id", Rev: botWrite.Rev})

	if ownerOpenID != "" {
		ownerRev, _, _ := declarationRev(declarations, "owner_open_id")
		ownerWrite, err := r.gateway.putVault("owner_open_id", ownerOpenID, ownerRev)
		if err != nil {
			return nil, fmt.Errorf("lark/owner_open_id was not stored (already written: %s): %w\nretry: printf '%%s' '%s' | amg vault put lark owner_open_id --url %s", writtenNames(writes), err, ownerOpenID, r.gatewayURL)
		}
		writes = append(writes, larkVaultWrite{Name: "owner_open_id", Rev: ownerWrite.Rev})
	}
	return writes, nil
}

// writtenNames lists what a partial failure actually committed, so a caller
// never has to infer it from the order of the writes.
func writtenNames(writes []larkVaultWrite) string {
	names := make([]string, 0, len(writes))
	for _, write := range writes {
		names = append(names, write.Name)
	}
	if len(names) == 0 {
		return "nothing"
	}
	return strings.Join(names, ", ")
}

func (r *larkSetupRun) nextSteps(ownerOpenID string) []string {
	ownerStep := fmt.Sprintf("amg vault list lark --url %s", r.gatewayURL)
	if ownerOpenID == "" {
		ownerStep = fmt.Sprintf("printf '%%s' 'ou_xxxxxxxx' | amg vault put lark owner_open_id --url %s", r.gatewayURL)
	}
	return []string{
		fmt.Sprintf("amg plugin enable lark --url %s", r.gatewayURL),
		ownerStep,
		fmt.Sprintf(`amg tool amg_subscribe --session <session-id> --url %s --json '{"i":"lark mentions","app":"lark","filters":[{"path":"data.mentions_bot","op":"eq","value":true}],"mode":"new-session","new-session-setup":{"instruction":"Handle the Feishu message that woke this session."}}'`, r.gatewayURL),
	}
}

func (r *larkSetupRun) emitPending(template string, begin larksetup.BeginResult) error {
	next := []string{fmt.Sprintf("amg lark setup --device-code '%s' --url %s", begin.DeviceCode, r.gatewayURL)}
	if r.asJSON {
		return r.printJSON(larkSetupOutput{
			Status:                  "pending",
			Template:                template,
			DeviceCode:              begin.DeviceCode,
			UserCode:                begin.UserCode,
			VerificationURI:         begin.VerificationURI,
			VerificationURIComplete: begin.VerificationURIComplete,
			ExpiresIn:               begin.ExpiresIn,
			Interval:                begin.Interval,
			NextSteps:               next,
		})
	}
	fmt.Printf("Open this link in Feishu to create the app:\n  %s\n\nConfirmation code: %s\nLink expires in %ds; poll interval %ds.\nNothing has been created yet.\n\nNext steps (copy as needed):\n  # After confirming in Feishu, continue polling from any machine:\n  %s\n", begin.VerificationURIComplete, begin.UserCode, begin.ExpiresIn, begin.Interval, next[0])
	return nil
}

func (r *larkSetupRun) emitConfigured(template string, credentials larksetup.Credentials, botOpenID, ownerOpenID string, writes []larkVaultWrite, plugin larkPluginState) error {
	next := r.nextSteps(ownerOpenID)
	if r.asJSON {
		return r.printJSON(larkSetupOutput{
			Status:      "configured",
			Template:    template,
			AppID:       credentials.AppID,
			BotOpenID:   botOpenID,
			OwnerOpenID: ownerOpenID,
			Vault:       writes,
			Plugin:      &plugin,
			NextSteps:   next,
		})
	}

	fmt.Println("Lark app is ready.")
	fmt.Printf("  app_id        %s\n", credentials.AppID)
	fmt.Printf("  bot_open_id   %s\n", botOpenID)
	if ownerOpenID == "" {
		fmt.Println("  owner_open_id not set yet")
	} else {
		fmt.Printf("  owner_open_id %s\n", ownerOpenID)
	}
	revs := make([]string, 0, len(writes))
	for _, write := range writes {
		revs = append(revs, fmt.Sprintf("%s rev %d", write.Name, write.Rev))
	}
	fmt.Printf("  vault         %s\n", strings.Join(revs, ", "))
	fmt.Printf("  plugin        lark installed, enabled (%s)\n", plugin.Note)

	fmt.Println("\nNext steps (copy as needed):")
	fmt.Println("  # 1. Confirm the plugin is enabled (retry this if setup reported a start failure)")
	fmt.Printf("  %s\n", next[0])
	fmt.Println("  # 2. Check the owner binding used by lark_thread_open")
	fmt.Printf("  %s\n", next[1])
	fmt.Println("  # 3. Bind the Feishu resource to an Agent owner (from a session via amg_resource_bind, or via CLI)")
	fmt.Printf("  amg resource bind lark <resource_id> --owner <owner_id> --url %s\n", r.gatewayURL)
	fmt.Println("  # 4. Subscribe from a registered session (example: a new session for every @mention)")
	fmt.Printf("  %s\n", next[2])
	return nil
}

func (r *larkSetupRun) printJSON(value larkSetupOutput) error {
	encoded, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return fmt.Errorf("encode result: %w", err)
	}
	fmt.Println(string(encoded))
	return nil
}
