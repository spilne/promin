# syntax=docker/dockerfile:1.7
# Build from the repository root: docker build -f examples/slack-agent/Dockerfile .
ARG BUN_IMAGE=oven/bun:1.4.4-alpine

# Only what decides which packages are installed, so that a change of code installs nothing.
FROM ${BUN_IMAGE} AS manifests
WORKDIR /src
COPY . .
RUN find . -type f ! -name package.json ! -path ./bun.lock -delete

FROM ${BUN_IMAGE} AS build
WORKDIR /src
COPY --from=manifests /src ./
RUN bun install --frozen-lockfile --ignore-scripts
COPY tsconfig.base.json tsconfig.json ./
COPY packages ./packages
COPY examples ./examples
RUN bun build --target=bun --conditions=@promin/source \
    examples/slack-agent/src/main.ts --outfile=/out/main.js

FROM ${BUN_IMAGE}
RUN apk add --no-cache git
WORKDIR /app
COPY --from=build /out/main.js /app/main.js
COPY packages/postgres/drizzle /app/migrations
USER 1000:1000
ENV HOME=/tmp
ENTRYPOINT ["bun", "/app/main.js"]
CMD ["worker"]
