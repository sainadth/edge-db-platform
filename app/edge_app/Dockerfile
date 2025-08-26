FROM python:3.9-alpine

# Install runtime dependencies
RUN apk add --no-cache iproute2 # Add iproute2 for tc

# Set the working directory in the container
WORKDIR /usr/src/app

# Copy the requirements file first to leverage Docker cache
COPY requirements.txt .

# Install any needed packages specified in requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

# Copy the rest of the application code
COPY edge_app.py .

# Run edge_app.py when the container launches
CMD ["python", "./edge_app.py"] 