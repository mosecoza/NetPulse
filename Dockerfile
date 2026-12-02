FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    NETPULSE_DATA_DIR=/var/lib/netpulse

WORKDIR /app

RUN addgroup --system netpulse \
    && adduser --system --disabled-password --ingroup netpulse --home /var/lib/netpulse netpulse \
    && mkdir -p /var/lib/netpulse \
    && chown netpulse:netpulse /var/lib/netpulse

COPY pyproject.toml README.md ./
COPY src ./src

RUN python -m pip install --no-cache-dir .

USER netpulse
VOLUME ["/var/lib/netpulse"]
STOPSIGNAL SIGTERM

ENTRYPOINT ["netpulse"]
