# syntax=docker/dockerfile:1.7
ARG BUN_IMAGE=oven/bun:1.4.4-alpine

FROM ${BUN_IMAGE} AS build
WORKDIR /src
COPY package.json bun.lock tsconfig.base.json tsconfig.json nx.json ./
COPY packages ./packages
COPY examples ./examples
RUN bun install --frozen-lockfile --ignore-scripts
RUN bun run build:ui
RUN mkdir -p /out && bun build --target=bun --conditions=@promin/source \
    packages/zorya-host/src/main.ts --outfile=/out/zorya-host.js
RUN bun build --target=bun --conditions=@promin/source \
    packages/zorya-host/src/migrate.ts --outfile=/out/zorya-migrate.js
RUN bun build --target=bun --conditions=@promin/source \
    packages/zorya-host/src/sandbox-main.ts --outfile=/out/zorya-sandbox-runner.js

FROM ${BUN_IMAGE} AS runtime
WORKDIR /app
COPY --from=build /out/zorya-host.js /app/zorya-host.js
COPY --from=build /out/zorya-migrate.js /app/zorya-migrate.js
COPY --from=build /out/zorya-sandbox-runner.js /app/zorya-sandbox-runner.js
COPY --from=build /src/packages/zorya/dist/public /app/public
COPY --from=build /src/packages/postgres/drizzle /app/migrations/workflow
COPY --from=build /src/packages/zorya/security-drizzle /app/migrations/security
RUN addgroup -S zorya && adduser -S -G zorya -u 10001 zorya
USER 10001:10001
ENV PORT=4100 \
    HOST=0.0.0.0 \
    ZORYA_UI_DIR=/app/public \
    ZORYA_WORKFLOW_MIGRATIONS=/app/migrations/workflow \
    ZORYA_SECURITY_MIGRATIONS=/app/migrations/security
EXPOSE 4100
HEALTHCHECK --interval=15s --timeout=4s --start-period=15s --retries=3 \
  CMD wget -qO- --tries=1 --timeout=3 http://127.0.0.1:${PORT}/api/ready || exit 1
STOPSIGNAL SIGTERM
ENTRYPOINT ["bun", "/app/zorya-host.js"]
