FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
COPY orchestration ./orchestration
COPY app ./app
RUN pip install --no-cache-dir '.[streaming]' && pip install --no-cache-dir dagster-webserver
CMD ["dagster", "dev", "-m", "orchestration.definitions"]
