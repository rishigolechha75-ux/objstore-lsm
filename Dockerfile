FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY lsm ./lsm
RUN useradd -m app && mkdir -p /data && chown app /data
USER app
ENV LSM_DATA_DIR=/data/db
EXPOSE 8000
CMD ["python", "-m", "lsm.cli", "--dir", "/data/db", "serve", "--host", "0.0.0.0", "--port", "8000"]
