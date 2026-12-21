FROM apache/superset:4.1.1

USER root
COPY requirements.txt /tmp/marketpulse-requirements.txt
RUN python -m pip install --no-cache-dir -r /tmp/marketpulse-requirements.txt \
    && rm /tmp/marketpulse-requirements.txt

USER superset
