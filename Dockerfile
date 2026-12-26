# App image for the pipeline CLI (sample mode needs no Java; the Spark
# stage additionally requires a JDK, provided by the spark profile in
# docker-compose.yml).
FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir -r requirements.txt \
    && pip install --no-cache-dir --no-deps .

COPY data/sample ./data/sample
COPY sql ./sql
COPY scripts ./scripts

# Run as a non-root user; data outputs go to a mounted volume.
RUN useradd --create-home appuser && mkdir -p /app/data && chown -R appuser /app
USER appuser

ENTRYPOINT ["nem-lakehouse"]
CMD ["run-sample"]
