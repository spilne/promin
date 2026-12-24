# Video, sound and pictures. docker build -t media -f media.Dockerfile .
FROM alpine:3.22
RUN apk add --no-cache git ffmpeg imagemagick python3 py3-pillow font-dejavu && \
    adduser -D -u 1000 agent && mkdir /workspace && chown agent /workspace
USER 1000
WORKDIR /workspace
