package main

import (
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/arcadia/amg/pkg/model"
)

// manifestJSON is the same plugin.json the gateway installs. Embedding it makes
// the declaration the only source of truth: the App this process serves and the
// App the manifest describes cannot drift, because they are one document.
//
//go:embed plugin.json
var manifestJSON []byte

// manifest is the part of plugin.json this process reads back.
type manifest struct {
	ID              string      `json:"id"`
	Name            string      `json:"name"`
	Version         string      `json:"version"`
	ProtocolVersion int         `json:"protocol_version"`
	Apps            []model.App `json:"apps"`
}

// loadApp returns the one App this plugin serves. Everything - schema, delivery,
// ask capability, credential declarations - comes from the embedded manifest, so
// a change there is the only way to change what the gateway compiles.
func loadApp() (model.App, error) {
	var m manifest
	if err := json.Unmarshal(manifestJSON, &m); err != nil {
		return model.App{}, fmt.Errorf("embedded plugin.json is not valid JSON: %w", err)
	}
	if m.ID == "" {
		return model.App{}, errors.New("embedded plugin.json declares no plugin id")
	}
	if len(m.Apps) != 1 {
		return model.App{}, fmt.Errorf("embedded plugin.json declares %d apps, this plugin serves exactly one", len(m.Apps))
	}
	app := m.Apps[0]
	if app.ID == "" {
		return model.App{}, errors.New("embedded plugin.json declares an app without an id")
	}
	if len(app.Schema) == 0 {
		return model.App{}, fmt.Errorf("embedded plugin.json app %q declares no event schema", app.ID)
	}
	if app.Ask == nil || app.Ask.AnswerType == "" {
		return model.App{}, fmt.Errorf("embedded plugin.json app %q must declare the ask capability and its answer event type", app.ID)
	}
	return app, nil
}
