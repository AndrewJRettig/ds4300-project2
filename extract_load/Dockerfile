FROM python:3.11-slim
WORKDIR /app
COPY extract_load/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY extract_load/extract_load.py ./
CMD ["python", "extract_load.py"]
