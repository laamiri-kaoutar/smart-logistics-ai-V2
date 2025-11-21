# Base image
FROM python:3.11-slim

# Set working directory
WORKDIR /app

# Copy FastAPI generator
COPY generator.py .

# Install dependencies
RUN pip install --no-cache-dir fastapi uvicorn websockets


# Expose port
EXPOSE 8000

# Run FastAPI
CMD ["uvicorn", "generator:app", "--host", "0.0.0.0", "--port", "8000"]
