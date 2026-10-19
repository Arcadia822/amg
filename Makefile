.PHONY: build check smoke mac

build:
	mkdir -p bin
	go build -o bin/amg ./cmd/amg

check: build
	go vet ./...
	go test -timeout 180s ./...
	go build -o bin/amg-mac ./cmd/amg-mac

smoke: build
	go run ./scripts/smoke.go --gateway-bin ./bin/amg --repo . --runtime-plugin examples/plugins/tern_runtime

mac: build
	go build -o bin/amg-mac ./cmd/amg-mac
	bash scripts/package-mac.sh
