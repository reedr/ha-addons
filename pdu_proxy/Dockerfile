FROM python:3.13-alpine
RUN pip install --no-cache-dir paho-mqtt==2.1.0
COPY proxy.py /proxy.py
CMD ["python3", "-u", "/proxy.py"]
