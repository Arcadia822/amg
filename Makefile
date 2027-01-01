.PHONY: build check check-channels check-tool-docs smoke mac package-server

build:
	mkdir -p bin
	go build -o bin/amg ./cmd/amg

check: build
	$(MAKE) check-tool-docs
	go vet ./...
	go test -timeout 180s ./...
	go build -o bin/amg-mac ./cmd/amg-mac
	$(MAKE) check-channels

check-tool-docs: build
	./bin/amg tools docgen --check docs/reference/tools.md

# The channel Apps are their own module (examples/plugins/channels), so the root
# `go test ./...` above never sees them. That split is what keeps the Feishu SDK
# out of the gateway's dependency graph; this target is what keeps the nested
# module inside `make check` anyway.
check-channels:
	cd examples/plugins/channels && go vet ./... && go test -timeout 300s ./...

smoke: build
	go run ./scripts/smoke.go --gateway-bin ./bin/amg --repo . --runtime-plugin examples/plugins/tern_runtime

mac: build
	go build -o bin/amg-mac ./cmd/amg-mac
	bash scripts/package-mac.sh

package-server:
	bash scripts/package-server.sh
