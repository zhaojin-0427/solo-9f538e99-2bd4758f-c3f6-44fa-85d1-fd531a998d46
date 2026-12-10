# Zero third-party runtime dependencies: the image only needs the Python
# standard library (sqlite3, http.server, socketserver, ...).
# Build context is the repository root; the hotseg/ package is copied in.
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app \
    TZ=UTC

WORKDIR /app

COPY hotseg/ /app/hotseg/
COPY requirements.txt /app/requirements.txt

# Fail the image build early on syntax errors.
RUN python -m compileall -q /app/hotseg

EXPOSE 8080

# Default command runs the directory API; compose overrides the command for
# brokers / sealers / scenario / loadgen.
CMD ["python", "-m", "hotseg.api_server"]
