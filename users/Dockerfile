FROM python:3.15-slim

# The directory where the next instructions and the service run
WORKDIR /app

# The list of packages, then the packages
COPY requirements.txt .
RUN pip install -r requirements.txt

# The code of the service
COPY app/ app