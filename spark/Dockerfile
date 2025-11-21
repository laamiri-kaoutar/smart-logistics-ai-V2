FROM apache/spark:3.5.1

WORKDIR /app

# Copie de tous les fichiers du répertoire Spark dans le conteneur
COPY . /app/

USER root
# Installation des dépendances Python nécessaires et nettoyage du cache
RUN apt-get update && \
    apt-get install -y python3-pip && \
    pip3 install --no-cache-dir pyspark pymongo pandas numpy && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

USER spark

# La CMD utilise maintenant le chemin absolu, synchronisé avec docker-compose.yml
CMD ["/opt/spark/bin/spark-submit", "/app/spark_stream.py"]