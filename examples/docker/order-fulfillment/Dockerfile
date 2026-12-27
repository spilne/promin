# ---------------------------------------------------------------------------
# Shared image for coordinator + workers. Same pattern as the video-pipeline
# example — one base image, compose overrides `command` per service.
# ---------------------------------------------------------------------------

FROM oven/bun:1.5

WORKDIR /app

COPY package.json bun.lock ./
COPY packages packages
COPY examples examples

# The example needs no native module, and duckdb has no prebuilt one for Bun.
RUN bun install --ignore-scripts

WORKDIR /app/examples/docker/order-fulfillment

CMD ["bun", "--conditions=@promin/source", "run", "coordinator.ts"]
