# Spark 3.5.3 (the PRC-06 image) plus pandas and pyarrow, which applyInPandasWithState needs.
# The image's Python is 3.8, so these are the last versions that support it.
FROM apache/spark:3.5.3-python3
USER root
RUN python3 -m pip install --no-cache-dir pandas==2.0.3 pyarrow==14.0.2
USER spark
