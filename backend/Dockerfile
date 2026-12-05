
FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .

# Upgrade pip
RUN python -m pip install --no-cache-dir --upgrade pip

# Install dependencies directly from official PyPI
RUN python -m pip install \
    --no-cache-dir \
    --timeout=300 \
    --retries=5 \
    --index-url https://pypi.org/simple \
    -r requirements.txt

COPY . .

EXPOSE 8000

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]

#docker build --progress=plain -t agrichat-backend ./backend