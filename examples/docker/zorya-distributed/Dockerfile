# Shared development image for the coordinator, workers, agent nodes, and
# smoke test. It intentionally runs workspace sources so this example always
# exercises the checkout it was built from.
FROM oven/bun:1.5.0-alpine

WORKDIR /app

COPY package.json bun.lock tsconfig.base.json tsconfig.json nx.json ./
COPY packages ./packages
COPY examples ./examples

# The example needs no native module, and duckdb has no prebuilt one for Bun.
RUN bun install --frozen-lockfile --ignore-scripts

WORKDIR /app/examples/docker/zorya-distributed

CMD ["bun", "--conditions=@promin/source", "run", "central.ts"]
