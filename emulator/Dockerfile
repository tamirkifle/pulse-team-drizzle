FROM python:3.12-slim

WORKDIR /app
COPY emulator.py /app/emulator.py

# TCP data port + HTTP control port
EXPOSE 9000 9001

# Default run: 10 devices @ 1 Hz, stream starts automatically.
# Override at run time, e.g.:
#   docker run -p 9000:9000 -p 9001:9001 pulse-emulator \
#       python emulator.py --profile soak-200 --seed 7 --scenario dropout
CMD ["python", "emulator.py"]
