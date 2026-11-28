FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# Install dependencies first for better layer caching.
COPY wheels /wheels
RUN pip install --no-cache-dir --no-index --find-links=/wheels aiokafka==0.11.0

# Application source.
COPY app.py headway_logic.py ./

# Run as a non-root user.
RUN useradd --create-home --uid 1000 appuser \
    && chown -R appuser:appuser /app
USER appuser

# The service is long-running; make shutdown signals reachable promptly.
STOPSIGNAL SIGTERM

CMD ["python", "app.py"]
