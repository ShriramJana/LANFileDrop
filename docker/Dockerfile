# Image for one LAN File Drop peer.
#
# Every container on the Compose bridge network gets its own IP address, so
# UDP broadcast discovery behaves exactly as it does between real machines
# on a LAN. Build context is the repository root:
#
#     docker build -f docker/Dockerfile -t lanfiledrop .

FROM python:3.12-slim

# iproute2 provides `tc`, used by bench/netem.sh to inject packet loss.
RUN apt-get update \
    && apt-get install -y --no-install-recommends iproute2 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY pyproject.toml README.md ./
COPY lanfiledrop ./lanfiledrop
# The application has no third-party dependencies; this only installs the
# package itself and the `lanfd` command.
RUN pip install --no-cache-dir .

COPY bench/netem.sh /usr/local/bin/netem
COPY docker/entrypoint.sh /usr/local/bin/lanfd-entrypoint
RUN chmod +x /usr/local/bin/netem /usr/local/bin/lanfd-entrypoint

# Show progress lines immediately in `docker logs` instead of buffering them.
ENV PYTHONUNBUFFERED=1

ENTRYPOINT ["lanfd-entrypoint"]
CMD ["--help"]
