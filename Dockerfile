# Cloud Run collector image. Built by: gcloud run jobs deploy ghost-collector --source .
FROM python:3.11-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/app/src
WORKDIR /app
RUN pip install --no-cache-dir "requests>=2.31" "google-cloud-storage>=2.14"
COPY src/ src/
COPY config/registry/ config/registry/
CMD ["python", "-m", "ghostbusters.collector.main"]
