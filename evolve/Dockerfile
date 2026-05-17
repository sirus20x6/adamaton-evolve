# evo-worker multi-stage Dockerfile.
#
# evo-worker subprocesses Python (the kernel evaluator wrapper) when
# EVO_SKIP_EVAL is false; the Pi-side container always runs with
# skip_eval=true since GPU evals belong on the workstation. We still
# ship python3 in the runtime image as a defensive measure so the
# worker can boot even if a stray run leaks a real-eval iteration.
#
# Build context MUST be the umbrella root (bin/adam ship sets it to "."),
# because evolve/go.mod uses replace directives like ../../core that
# point at sibling sub-repos. --platform=$BUILDPLATFORM pins this stage
# to the workstation's native arch (amd64); GOARCH=$TARGETARCH cross-
# compiles to whatever the runtime image will be.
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
    -o /out/evo-worker ./evolve/evolve/cmd/evo-worker

FROM alpine:3.21
RUN apk --no-cache add ca-certificates tzdata python3
COPY --from=build /out/evo-worker /usr/local/bin/evo-worker
ENTRYPOINT ["/usr/local/bin/evo-worker"]
