.PHONY: test build release clean

GO ?= go
VERSION ?= 0.1.0

# Build the platform used by the local Linux deployment.
release:
	@rm -rf dist
	@mkdir -p dist
	@cp module.yaml openapi.json dist/
	GOOS=linux GOARCH=amd64 $(GO) build -trimpath -o dist/prusaraker_linux_amd64 .

build:
	@mkdir -p dist
	$(GO) build -trimpath -o dist/prusaraker_$$(go env GOOS)_$$(go env GOARCH) .

test:
	$(GO) test ./...

clean:
	rm -rf dist
