FROM python:3.11-slim

WORKDIR /app

COPY producer/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir --default-timeout=120 --retries 10 -r /app/requirements.txt

COPY producer/producer.py /app/producer.py
COPY schemas /app/schemas

ENTRYPOINT ["python", "/app/producer.py"]
