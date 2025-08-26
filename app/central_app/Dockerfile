FROM python:3.9-alpine

# Install build dependencies for psycopg2 and runtime deps
RUN apk add --no-cache postgresql-dev gcc python3-dev musl-dev iproute2

# Set the working directory in the container
WORKDIR /usr/src/app

# Copy the requirements file first
COPY requirements.txt .

# Install Python dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Copy the rest of the application code
COPY central_app.py .

# Run central_app.py when the container launches
CMD ["python", "./central_app.py"] 