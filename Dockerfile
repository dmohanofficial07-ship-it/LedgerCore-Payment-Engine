FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app
RUN useradd --create-home --uid 10001 ledgercore
COPY pyproject.toml ./
COPY src ./src
COPY migrations ./migrations
COPY alembic.ini ./
COPY scripts ./scripts
RUN pip install --no-cache-dir . && chown -R ledgercore:ledgercore /app

USER ledgercore
EXPOSE 8000
CMD ["uvicorn", "ledgercore.api.main:app", "--host", "0.0.0.0", "--port", "8000"]

