FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY wheels /wheels
RUN pip install --no-cache-dir --no-index --find-links=/wheels aiokafka==0.15.0

COPY transform.py main.py ./

RUN useradd --create-home --uid 10001 appuser
USER appuser

# Stateless transform: all state is in-memory and rebuilt from the stream.
CMD ["python", "main.py"]
