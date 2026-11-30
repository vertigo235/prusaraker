.PHONY: test build build-proxy release clean

GO ?= go
VERSION ?= 0.1.0

# Build the platform used by the local Linux deployment.
release:
	@rm -rf dist
	@mkdir -p dist
	@cp module.yaml openapi.json orca_prusaraker_agent.py dist/
	GOOS=linux GOARCH=amd64 $(GO) build -trimpath -o dist/prusaraker_linux_amd64 .
	GOOS=linux GOARCH=amd64 $(GO) build -trimpath -o dist/prusaraker-proxy_linux_amd64 ./cmd/prusaraker-proxy

build:
	@mkdir -p dist
	$(GO) build -trimpath -o dist/prusaraker_$$(go env GOOS)_$$(go env GOARCH) .

build-proxy:
	@mkdir -p dist
	$(GO) build -trimpath -o dist/prusaraker-proxy_$$(go env GOOS)_$$(go env GOARCH) ./cmd/prusaraker-proxy

test:
	$(GO) test ./...
	python3 -m unittest discover -s tests -p 'test_*.py'

clean:
	rm -rf dist
