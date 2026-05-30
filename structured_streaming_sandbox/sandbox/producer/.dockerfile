# FROM python:3.14-slim
# WORKDIR /app
# COPY generate.py .
# ARG PYTHONUNBUFFERED=1
# CMD ["python", "generate.py"]

FROM python:3.14-slim

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y \
    && pip install poetry 


COPY generate.py /app/generate.py
COPY generate_start.sh /app/generate_start.sh
WORKDIR /app

CMD ["sh", "/app/generate_start.sh"]
