package smokelib

import "time"

// Exported aliases and thin wrappers used by scripts/smoke_test.go.

type WireTrigger = wireTrigger
type NativeTransport = nativeTransport
type NamedInbox = namedInbox
type Env = env
type Config = config

const (
	NativeTransportLocal = nativeTransportLocal
	NativeTransportSSH   = nativeTransportSSH
)

func (c Config) Scenario() string { return c.scenario }

func (e *Env) ProviderEnv(key string) (string, bool) { return e.providerEnv(key) }

func NewEnvWithManifestEnv(manifestEnv map[string]string) *Env {
	return &env{runtime: runtimeTarget{manifestEnv: manifestEnv}}
}

func (b namedInbox) Evidence() map[string]any { return b.evidence() }

func NativeSessionRefs(trigger wireTrigger, envLookup func(string) (string, bool)) ([]string, []string, string, nativeShape, nativeTransport, error) {
	return nativeSessionRefs(trigger, envLookup)
}

func RunNativeCapture(argv []string, timeout time.Duration) (string, error) {
	return runNativeCapture(argv, timeout)
}

func NativeTernRemoteHost(runtimeID string, envLookup func(string) (string, bool)) (nativeTernReach, error) {
	return nativeTernRemoteHost(runtimeID, envLookup)
}

func NativeHerdrCommands(entry []string, rawRef string) ([]string, []string, string, nativeTransport, bool) {
	return nativeHerdrCommands(entry, rawRef)
}

func OpenEnvelope(content string) (map[string]any, error) {
	return openEnvelope(content)
}

func ScenarioMatches(scenarioList, name string) bool {
	return scenarioMatches(scenarioList, name)
}

func ParseConfig(args []string) (Config, error) {
	return parseConfig(args)
}

func TokenFingerprint(secret string) string {
	return tokenFingerprint(secret)
}

func IsRetiredInboxAddress(channel string) bool {
	return isRetiredInboxAddress(channel)
}
