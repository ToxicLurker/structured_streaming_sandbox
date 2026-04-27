FROM python:3.14-slim
WORKDIR /app
COPY generate.py .
ARG PYTHONUNBUFFERED=1
CMD ["python", "generate.py"]