.PHONY: test build build-proxy release clean release-checksums

GO ?= go
VERSION ?= 0.3.11

# The release directory is dist/: the built bundle (ui/dist), the module and
# the proxy binary, and checksums.txt over all of it — the layout
# `module add -from` reads.
release:
	@rm -rf dist
	@mkdir -p dist
	@(cd client && pnpm run build >/dev/null)
	@(cd ui && pnpm run build >/dev/null)
	@cp -R ui/dist/. dist/
	@cp orca_prusaraker_agent.py openapi.json dist/
	@CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO) build -trimpath -o dist/prusaraker_linux_amd64 .
	@CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO) build -trimpath -o dist/prusaraker-proxy_linux_amd64 ./cmd/prusaraker-proxy
	@cd dist && find . -type f ! -name checksums.txt | sed 's|^\./||' | LC_ALL=C sort | xargs sha256sum > checksums.txt
	@cat dist/checksums.txt

build:
	@mkdir -p dist
	CGO_ENABLED=0 $(GO) build -trimpath -o dist/prusaraker_$$(go env GOOS)_$$(go env GOARCH) .

build-proxy:
	@mkdir -p dist
	$(GO) build -trimpath -o dist/prusaraker-proxy_$$(go env GOOS)_$$(go env GOARCH) ./cmd/prusaraker-proxy

test:
	$(GO) test ./...
	python3 -m unittest discover -s tests -p 'test_*.py'

check-ui:
	@(cd ui && pnpm run check)

docker-proxy: release
	docker build -f proxy.Dockerfile -t prusaraker-proxy:local .

clean:
	rm -rf dist
