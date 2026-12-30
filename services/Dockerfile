FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir "aiokafka>=0.12,<1" "asyncpg>=0.30,<1"
COPY reader/ ./reader/
ENV PYTHONUNBUFFERED=1
