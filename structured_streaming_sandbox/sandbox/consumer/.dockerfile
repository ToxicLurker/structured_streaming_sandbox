# Use the latest LTS Ubuntu as a base
FROM ubuntu:24.04

# Avoid prompts during installation
ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y \
    python3 \
    python3-pip \
    openjdk-17-jdk \
    pipx \
    && rm -rf /var/lib/apt/lists/* \
    && pipx install poetry 


COPY stream.py /app/stream.py
COPY stream_start.sh /app/stream_start.sh
WORKDIR /app

CMD ["sh", "/app/stream_start.sh"]

# Set default command
# CMD ["sleep", "10000"]
