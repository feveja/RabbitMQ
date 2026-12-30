FROM python:3.12-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1

COPY docker/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ ./

CMD ["python", "worker.py"]
