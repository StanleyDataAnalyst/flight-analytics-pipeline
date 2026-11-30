FROM python:3.11-slim-bookworm
WORKDIR /app
COPY requirements-producer.txt .
RUN pip install --no-cache-dir -r requirements-producer.txt
COPY src/events.py src/producer.py ./
CMD ["python", "-u", "producer.py"]
