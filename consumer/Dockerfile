FROM python:3.11-slim

WORKDIR /app

COPY consumer/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir --default-timeout=120 --retries 10 -r /app/requirements.txt

COPY consumer/app.py /app/app.py
COPY schemas /app/schemas
COPY cassandra /app/cassandra

CMD ["python", "/app/app.py"]
