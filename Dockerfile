FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt
COPY ingest ./ingest
COPY mock_api ./mock_api
COPY pipelines ./pipelines
COPY tests ./tests
RUN useradd --create-home app && mkdir -p data && chown -R app /app
USER app
ENTRYPOINT ["python", "-m", "ingest"]
CMD ["run", "pipelines/crm.yaml"]
