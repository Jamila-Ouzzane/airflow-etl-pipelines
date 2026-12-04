FROM python:3.12-slim

WORKDIR /app
RUN pip install --no-cache-dir "streamlit>=1.49,<2" "pandas>=2.2,<3"
COPY app.py /app/app.py

EXPOSE 8501
CMD ["streamlit", "run", "/app/app.py", "--server.address=0.0.0.0", "--server.port=8501", "--server.headless=true"]
