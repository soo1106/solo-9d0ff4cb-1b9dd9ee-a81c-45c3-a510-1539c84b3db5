FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

# 三类服务共用同一镜像，靠 command 区分入口
EXPOSE 8000 8010 8011 8020
CMD ["uvicorn", "app.coordinator:app", "--host", "0.0.0.0", "--port", "8020"]
