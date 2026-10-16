FROM python:3.12-slim
WORKDIR /app
COPY console.py console.html ./
EXPOSE 8080
CMD ["python", "-u", "console.py", "--port", "8080"]
