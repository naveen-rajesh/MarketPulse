FROM python:3.12-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1

# no torch here: the services score the autoencoder with NumPy (see autoencoder.py)
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY marketpulse ./marketpulse
COPY services ./services
COPY models ./models

# one image, many services: pick with the command
CMD ["python", "-m", "services.detect"]
