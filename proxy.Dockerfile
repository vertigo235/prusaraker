FROM alpine:3.20

RUN addgroup -S prusaraker && adduser -S prusaraker -G prusaraker -H

COPY dist/prusaraker-proxy_linux_amd64 /usr/local/bin/prusaraker-proxy

USER prusaraker
ENTRYPOINT ["/usr/local/bin/prusaraker-proxy"]
CMD ["-config", "/config/prusaraker-proxy.json"]
