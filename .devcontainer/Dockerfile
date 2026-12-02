ARG TELEGRAF_VERSION
FROM telegraf:${TELEGRAF_VERSION} AS telegraf
FROM mcr.microsoft.com/devcontainers/python:3-3.14-trixie

COPY --from=telegraf /usr/bin/telegraf /usr/bin/telegraf
