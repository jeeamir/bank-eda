FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /service

# сначала только зависимости: этот слой кэшируется и не пересобирается при каждой правке кода
COPY requirements.txt .
RUN pip install -r requirements.txt

# потом код и миграции
COPY app ./app
COPY migrations ./migrations
COPY alembic.ini .

# не запускаем сервис от root
RUN chmod -R a+rX /service && useradd --create-home --uid 1000 appuser
USER appuser

EXPOSE 8000

# при старте: применить миграции, затем запустить API
CMD ["sh", "-c", "alembic upgrade head && uvicorn app.main:app --host 0.0.0.0 --port 8000"]