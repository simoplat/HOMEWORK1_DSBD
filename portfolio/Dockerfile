FROM python:3.12-slim
WORKDIR /srv
COPY requirements.txt .
RUN pip install -r requirements.txt
COPY app app
COPY proto proto
# genera gli stub gRPC e rende relativo l'import generato
RUN mkdir -p app/generated \
 && python -m grpc_tools.protoc -I proto --python_out=app/generated --grpc_python_out=app/generated proto/portfolio.proto \
 && sed -i 's/^import portfolio_pb2 as/from . import portfolio_pb2 as/' app/generated/portfolio_pb2_grpc.py
EXPOSE 8003
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8003"]
