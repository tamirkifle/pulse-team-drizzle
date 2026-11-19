# REL-07: py-spy for the bench (src/tools/bench/bench.py soak --profile-tools).
# The bench runs it with --pid container:<target> and --cap-add SYS_PTRACE, so it
# sees the target's processes and samples every Python one for a fixed time.
FROM python:3.12-slim
RUN pip install --no-cache-dir py-spy==0.4.0
COPY record.py /record.py
ENTRYPOINT ["python3", "/record.py"]
