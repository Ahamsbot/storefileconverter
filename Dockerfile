FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /srv

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
RUN useradd --create-home vault
USER vault

EXPOSE 8000
HEALTHCHECK --interval=60s --timeout=10s --start-period=60s CMD \
  python -c "import os,urllib.request;urllib.request.urlopen('http://127.0.0.1:%s/' % os.environ.get('PORT','8000'),timeout=5)"
CMD ["python", "-m", "app.supervisor"]
