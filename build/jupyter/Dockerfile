ARG SPARK_VERSION
ARG ICEBERG_CLIENT_VERSION
FROM lakehome/spark:${SPARK_VERSION}-ice${ICEBERG_CLIENT_VERSION}
ARG JUPYTER_VERSION
ARG NB_UID
ARG NB_GID
USER root
RUN groupadd -g ${NB_GID} notebook && useradd -u ${NB_UID} -g ${NB_GID} -d '/home/spark' -m notebook
RUN pip install jupyterlab==${JUPYTER_VERSION}
ENV PYTHONPATH='/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip'
ENV HOME='/home/spark'
ENV PYSPARK_PYTHON='python3'
USER ${NB_UID}