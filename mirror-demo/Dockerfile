FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    DATA_DIR=/data

WORKDIR /app

# compose 的构建上下文是 mirror-demo/，依赖清单在 app/ 下
COPY app/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 只把 Flask 应用（app.py / storage.py / templates）放进 /app
COPY app/ .

RUN mkdir -p /data
VOLUME ["/data"]

EXPOSE 5000

CMD ["python", "app.py"]
