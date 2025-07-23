# Use a Python base image
FROM python:3.12

# Set the working directory in the container
WORKDIR /app

# Copy the requirements file and install dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy your Python script
COPY kafka-payment-confluent.py .

# Define the command to run your script
# ENTRYPOINT sets the primary command, CMD provides default arguments
# You can override CMD arguments when submitting the AWS Batch job
ENTRYPOINT ["python", "kafka-payment-confluent.py"]
# CMD ["default_argument"] # Example of a default argument