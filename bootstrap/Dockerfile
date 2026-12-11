FROM python:3.11-slim
WORKDIR /app
COPY bootstrap/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY bootstrap/load_sources.py bootstrap/schema.sql ./
CMD ["python", "load_sources.py"]
