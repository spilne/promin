# Tables, charts and documents. docker build -t data -f data.Dockerfile .
FROM python:3.13-slim
RUN apt-get update && apt-get install -y --no-install-recommends git && rm -rf /var/lib/apt/lists/* && \
    pip install --no-cache-dir pandas duckdb matplotlib openpyxl && \
    useradd -u 1000 -m agent && mkdir /workspace && chown agent /workspace
ENV MPLCONFIGDIR=/tmp/matplotlib
USER 1000
WORKDIR /workspace
