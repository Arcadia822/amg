package runtime

import (
	"context"
	"errors"

	"github.com/arcadia/amg/internal/model"
)

// PluginRuntime is the runtime surface one backend exposes to the directory.
// *plugin.ExternalPluginHost implements it over a local stdio plugin; the
// outbound host backend implements the same five methods over its command
// stream. The stdio process, read pump, generation and request matching stay
// owned by ExternalPluginHost alone and are never duplicated here.
type PluginRuntime interface {
	DeclaredRuntimes() []model.RuntimeSpec
	CachedRuntimeStatus(spec model.RuntimeSpec) model.RuntimeSpec
	RuntimeStatus(ctx context.Context, spec model.RuntimeSpec) model.RuntimeSpec
	CreateRuntimeSession(ctx context.Context, req model.RuntimeCreateRequest) (model.RuntimeCreateResult, error)
	RuntimeRequestStatus(ctx context.Context, spec model.RuntimeSpec, requestID string) (model.RuntimeCreateResult, error)
}

// Claim is one runtime id a local plugin claims together with the backend that
// serves it. A claim reserves the id for its owner even while the plugin is
// disabled; only an uninstall releases it.
type Claim struct {
	Spec    model.RuntimeSpec
	Backend PluginRuntime
}

// Owner is the single ownership authority a plugin's runtime declarations must
// claim from. The Hub runtime directory implements it; a registry wired without
// one keeps its own local-only collision check for the host-side export view.
type Owner interface {
	ClaimLocal(ownerID string, claims []Claim) error
	ReleaseLocal(ownerID string)
}

// Registration and generation failures. They are sentinels so the HTTP surface
// maps them to stable status codes instead of inspecting error text.
var (
	ErrUnsupportedVersion   = errors.New("unsupported host transport version")
	ErrHostAlreadyConnected = errors.New("host_already_connected")
	ErrRuntimeConflict      = errors.New("runtime_conflict")
	ErrGenerationGone       = errors.New("generation is not current")
)
