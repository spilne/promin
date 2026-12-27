# Two small repositories, a sandbox image that holds one of them, and the fakes.
FROM alpine:3.22 AS repositories
RUN apk add --no-cache git
ENV GIT_AUTHOR_DATE=2026-01-01T00:00:00Z GIT_COMMITTER_DATE=2026-01-01T00:00:00Z
RUN git config --global user.name smoke && git config --global user.email smoke@example.invalid && \
    git config --global init.defaultBranch main && mkdir -p /work/api /work/client /git && \
    cd /work/api && git init -q && echo 'echo $(($1 - $2))' > add.sh && \
    echo '[ "$(sh add.sh 2 3)" = 5 ] && echo PASS || { echo FAIL; exit 1; }' > test.sh && \
    git add -A && git commit -qm base && git clone -q --bare . /git/api.git && \
    cd /work/client && git init -q && echo 'calls add.sh of api' > README.md && \
    git add -A && git commit -qm base && git clone -q --bare . /git/client.git

FROM alpine:3.22 AS sandbox
RUN apk add --no-cache git && adduser -D -u 1000 dev && mkdir /workspace && chown dev /workspace
COPY --from=repositories --chown=1000:1000 /work/api /workspace/repo
USER 1000
WORKDIR /workspace/repo

# A recording to cut: 20 seconds of a test picture and a tone.
FROM slack-agent-media:smoke AS recording
RUN ffmpeg -loglevel error -f lavfi -i testsrc=size=640x360:rate=25 -f lavfi -i sine=440 \
    -t 20 -c:v libx264 -preset ultrafast -pix_fmt yuv420p -c:a aac /workspace/talk.mp4

FROM oven/bun:1.4.4-alpine AS fakes
RUN apk add --no-cache git git-daemon
COPY --from=repositories --chown=1000:1000 /git /git
COPY --from=recording /workspace/talk.mp4 /files/talk.mp4
COPY examples/slack-agent/smoke/fakes.ts /app/fakes.ts
USER 1000
CMD ["bun", "/app/fakes.ts"]
