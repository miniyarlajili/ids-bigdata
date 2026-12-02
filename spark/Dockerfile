# Image Spark officielle + bibliothÃ¨ques Python utiles au projet
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root
RUN pip3 install --no-cache-dir pandas==2.2.3 pyarrow==17.0.0 matplotlib==3.9.2 pyyaml==6.0.2 \
    elasticsearch==8.17.0

# Connecteur Kafka pour Spark Structured Streaming (intÃ©grÃ© Ã  l'image : pas de
# tÃ©lÃ©chargement --packages au lancement, fonctionne hors ligne, identique sur master et worker)
RUN python3 - <<'PY'
import urllib.request
base = "https://repo1.maven.org/maven2/"
for jar in [
    "org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar",
    "org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar",
    "org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar",
    "org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar",
]:
    urllib.request.urlretrieve(base + jar, "/opt/spark/jars/" + jar.rsplit("/", 1)[1])
    print("ok", jar)
PY

# Clients NoSQL de la dÃ©tection temps rÃ©el (Cassandra : historique, Redis : Ã©tat temps rÃ©el)
# Les fichiers .whl de spark/wheels/ (facultatifs) servent si PyPI est injoignable depuis Docker
# (proxy, antivirus) : python -m pip download ... -d spark/wheels (voir README, dépannage)
COPY wheels/ /tmp/wheels/
RUN pip3 install --no-cache-dir --find-links /tmp/wheels cassandra-driver==3.29.2 redis==5.2.1

ENV PATH="/opt/spark/bin:${PATH}"
ENV PYSPARK_PYTHON=python3
WORKDIR /opt/project
