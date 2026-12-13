FROM python:3.12.8-slim-bookworm
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY kafka_delivery.py replay_cursor.py taxi_replay.py ./
ENTRYPOINT ["python", "/app/taxi_replay.py"]
