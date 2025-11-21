# Base image
FROM python:3.11-slim
ENV PYTHONUNBUFFERED=1

# Set working directory
WORKDIR /app

# Copy bridge code
COPY bridge.py .

# Install dependencies (if any)
RUN pip install --no-cache-dir websockets 

# Expose port for TCP socket
EXPOSE 9000

# Run bridge
CMD ["python", "bridge.py"]
