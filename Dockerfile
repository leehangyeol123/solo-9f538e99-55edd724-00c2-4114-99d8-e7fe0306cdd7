# 关停演练平台镜像：控制面 FastAPI + 样例服务脚本（样例由控制面以真实子进程拉起）
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    DRILL_RUNS_DIR=/app/runs \
    ORCHESTRATOR_BASE_URL=http://127.0.0.1:8000

WORKDIR /app

# 先装依赖以利用层缓存
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 拷贝应用代码（控制面、样例服务、仪表盘、端到端脚本）
COPY app ./app
COPY web ./web
COPY scripts ./scripts

# 非 root 运行；运行产物目录需可写
RUN useradd --create-home --uid 10001 drill \
    && mkdir -p /app/runs \
    && chown -R drill:drill /app/runs /app/scripts
USER drill

EXPOSE 8000

HEALTHCHECK --interval=5s --timeout=3s --start-period=8s --retries=12 \
    CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/api/health', timeout=3).status==200 else 1)"

# 控制面监听 0.0.0.0；它拉起的样例子进程在同一容器内通过 127.0.0.1 互联
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
