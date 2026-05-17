# dataset-worker multi-stage Dockerfile.
#
# Mirrors evolve/evolve/Dockerfile: the build context MUST be the
# umbrella root (bin/adam ship sets it to "."), because the module's
# go.mod uses relative replace directives like ../../core that point
# at sibling sub-repos. --platform=$BUILDPLATFORM pins this stage to
# the workstation's native arch (amd64); GOARCH=$TARGETARCH cross-
# compiles to whatever the runtime image will be (arm64 for the Pi,
# amd64 for blackwell, etc.).
FROM --platform=$BUILDPLATFORM golang:1.25-trixie AS build
ARG TARGETARCH
WORKDIR /src
COPY go.work go.work.sum* ./
COPY core ./core
COPY knowledge ./knowledge
COPY deepresearch ./deepresearch
COPY delegator ./delegator
COPY evolve ./evolve
COPY platform ./platform

RUN CGO_ENABLED=0 GOOS=linux GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags='-s -w' \
    -o /out/dataset-worker ./evolve/dataset-manager/cmd/dataset-worker

FROM alpine:3.21
RUN apk --no-cache add ca-certificates tzdata
COPY --from=build /out/dataset-worker /usr/local/bin/dataset-worker
ENTRYPOINT ["/usr/local/bin/dataset-worker"]
