# syntax=docker/dockerfile:1

# The binary is pre-built on the host by `make bin/consumer`. Nothing in this
# Dockerfile needs network access, which sidesteps the case where the build
# container cannot reach proxy.golang.org (common on Linux Docker Engine
# setups with restrictive bridge networking).
FROM alpine:3.20

COPY bin/consumer /consumer

USER 65534:65534
EXPOSE 8080

ENTRYPOINT ["/consumer"]