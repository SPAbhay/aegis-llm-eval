# 1. Start with a lightweight Linux image that has Python pre-installed
FROM python:3.12-slim

# 2. Set the working directory inside the container
WORKDIR /app

# 3. Copy our requirements file and install the dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 4. Copy our actual agent code into the container
COPY critic.py .

# 5. The command to run when the container wakes up
CMD ["python", "critic.py"]