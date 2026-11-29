FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

COPY wheels /wheels
RUN pip install --no-cache-dir --no-index --find-links=/wheels aiokafka==0.15.0

COPY main.py ./

RUN useradd --create-home --uid 10001 appuser
USER appuser

# Exec form so the process receives SIGTERM directly and can flush the producer.
CMD ["python", "-u", "main.py"]
