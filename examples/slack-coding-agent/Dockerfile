# syntax=docker/dockerfile:1.7
# Build from the repository root: docker build -f examples/slack-coding-agent/Dockerfile .
ARG BUN_IMAGE=oven/bun:1.4.4-alpine

FROM ${BUN_IMAGE} AS build
WORKDIR /src
COPY package.json bun.lock tsconfig.base.json tsconfig.json nx.json ./
COPY packages ./packages
COPY examples ./examples
RUN bun install --frozen-lockfile --ignore-scripts
RUN bun build --target=bun --conditions=@promin/source \
    examples/slack-coding-agent/src/main.ts --outfile=/out/main.js

FROM ${BUN_IMAGE}
RUN apk add --no-cache git
WORKDIR /app
COPY --from=build /out/main.js /app/main.js
COPY packages/postgres/drizzle /app/migrations
USER 1000:1000
ENV HOME=/tmp
ENTRYPOINT ["bun", "/app/main.js"]
CMD ["worker"]
