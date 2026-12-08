FROM python:3.11-slim

WORKDIR /opt/workspace

RUN pip install --no-cache-dir \
    streamlit==1.33.0 \
    plotly==5.20.0 \
    pandas==2.2.1 \
    pyarrow==15.0.2 \
    numpy==1.26.4 \
    requests==2.31.0

EXPOSE 8501

CMD ["streamlit", "run", "src/app/dashboard.py", "--server.port=8501", "--server.address=0.0.0.0"]
