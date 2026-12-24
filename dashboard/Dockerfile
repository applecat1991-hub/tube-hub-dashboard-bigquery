FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt
COPY app.py /app/app.py
COPY crashlytics_api.py /app/crashlytics_api.py
COPY hub_login.py /app/hub_login.py
COPY store_revenue.py /app/store_revenue.py
COPY public /app/public
COPY sql /app/sql
COPY reports /app/reports
ENV PYTHONUNBUFFERED=1 PORT=8080
CMD ["sh", "-c", "exec gunicorn --bind 0.0.0.0:${PORT:-8080} --workers 1 --threads 6 --timeout 240 app:app"]
