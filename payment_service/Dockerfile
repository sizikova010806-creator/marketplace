FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -i https://pypi.tuna.tsinghua.edu.cn/simple --trusted-host pypi.tuna.tsinghua.edu.cn --default-timeout=100 -r requirements.txt

COPY main.py .
COPY payment_pb2.py .
COPY payment_pb2_grpc.py .
COPY obs.py .

EXPOSE 8000
EXPOSE 50051

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]