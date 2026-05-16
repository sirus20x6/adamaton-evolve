# Container image for evo-worker. Same two-stage strategy as the
# skills, reindex, and dispatch workers — cross-compile on the host,
# bake a thin Alpine runtime. Needed because evo-worker historically
# only ran via systemd/evo-worker@.service on bare metal; the Pi's
# stack is docker-compose so we containerize alongside the others.
#
# evo-worker subprocesses Python (the kernel evaluator wrapper) when
# EVO_SKIP_EVAL is false, but the Pi-side container should always run
# in skip_eval=true mode — GPU evals belong on the workstation. We
# only ship python3 in the runtime image as a defensive measure so
# evo-worker can boot even if a stray run leaks a real-eval iteration.
#
# Build with `make pi-evo-worker` then:
#   docker buildx build --platform linux/arm64 \
#     -t evo-evo-worker:dev --output type=docker \
#     -f evolve/Dockerfile bin/

FROM alpine:3.21
RUN apk --no-cache add ca-certificates tzdata python3
COPY evo-worker.arm64 /usr/local/bin/evo-worker
ENTRYPOINT ["/usr/local/bin/evo-worker"]
