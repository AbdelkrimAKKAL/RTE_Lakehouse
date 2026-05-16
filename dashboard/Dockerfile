# ============================================================
#  Image Streamlit
#  Build depuis ./dashboard/
# ============================================================

FROM python:3.11-slim

WORKDIR /app

# Dépendances d'abord (layer caché si requirements.txt ne change pas)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Code source copié en dernier (rebuild rapide si seul le code change)
COPY . .

EXPOSE 8501

HEALTHCHECK CMD curl --fail http://localhost:8501/_stcore/health || exit 1

ENTRYPOINT ["streamlit", "run", "app.py", \
    "--server.port=8501", \
    "--server.address=0.0.0.0", \
    "--server.headless=true", \
    "--server.runOnSave=true"]
