FROM apache/spark:3.5.1-python3

USER root

RUN apt-get update && \
    apt-get install -y --no-install-recommends python3-pip && \
    rm -rf /var/lib/apt/lists/* && \
    pip3 install --no-cache-dir --upgrade pip && \
    pip3 install --no-cache-dir \
        "numpy<2" \
        pandas \
        pyarrow \
        scipy \
        scikit-learn

WORKDIR /opt/workspace
