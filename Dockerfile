FROM python:3.11-slim

WORKDIR /app

# Install curl and iputils-ping for container networking inspection
RUN apt-get update && apt-get install -y curl iputils-ping && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

EXPOSE 5000

CMD ["python", "-u", "raft_node.py"]
