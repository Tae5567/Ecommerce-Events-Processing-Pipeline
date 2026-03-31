FROM python:3.11-slim

WORKDIR /app

# System deps
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc librdkafka-dev curl \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.processor.txt .
RUN pip install --no-cache-dir -r requirements.processor.txt

COPY kafka/ ./kafka/

ENV PYTHONUNBUFFERED=1
ENV PYTHONPATH=/app

CMD ["python", "kafka/consumers/stream_processor.py"]
