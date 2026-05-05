FROM python:3.11-slim

WORKDIR /app

# ---- install engine package ----
COPY data-engine /engine
WORKDIR /engine
RUN pip install -e .

# ---- install tester deps ----
WORKDIR /app
COPY tester/requirements.txt .
RUN pip install -r requirements.txt

# ---- copy GUI code ----
COPY tester  .

EXPOSE 8501

CMD ["streamlit", "run", "app.py", "--server.port=8501", "--server.address=0.0.0.0"]
