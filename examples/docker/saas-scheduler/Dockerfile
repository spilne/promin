# ---------------------------------------------------------------------------
# Shared image for coordinator + workers. Same pattern as other examples —
# one base image, compose overrides `command` per service.
# ---------------------------------------------------------------------------

FROM oven/bun:1.5

WORKDIR /app

COPY package.json bun.lock ./
COPY packages packages
COPY examples examples

# The example needs no native module, and duckdb has no prebuilt one for Bun.
RUN bun install --ignore-scripts

WORKDIR /app/examples/docker/saas-scheduler

CMD ["bun", "--conditions=@promin/source", "run", "coordinator.ts"]
