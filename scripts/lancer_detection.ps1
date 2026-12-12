# Lance la détection d'anomalies Spark Streaming (séance S18).
# Prérequis : pile démarrée (scripts\demarrer.ps1), topics créés, seuils chargés dans Redis.
#
# Usage (PowerShell) :
#   & "D:\3GL Alt\mini projet big data et erp\Mini Projet Big Data\scripts\lancer_detection.ps1"
# Arrêt : Ctrl+C. Au redémarrage, Spark reprend au dernier offset traité (spark\checkpoints\detection).
$ErrorActionPreference = "Stop"
$racine = Split-Path -Parent $PSScriptRoot
$compose = Join-Path $racine "docker-compose.yaml"

Write-Host "1. Conteneur Spark (Jupyter)..."
docker compose -f "$compose" --profile spark up -d --pull never ed-pyspark-jupyter
if ($LASTEXITCODE -ne 0) { throw "Le conteneur Spark n'a pas démarré" }

Write-Host "2. Table Cassandra des alertes (idempotent)..."
docker compose -f "$compose" exec -T cassandra cqlsh -f /schema/schema.cql
if ($LASTEXITCODE -ne 0) { throw "Échec du schéma Cassandra" }

Write-Host "3. Bibliothèques Python du job (versions fixes)..."
docker compose -f "$compose" exec -T ed-pyspark-jupyter pip install --quiet redis==5.0.8 cassandra-driver==3.29.2
if ($LASTEXITCODE -ne 0) { throw "Échec de l'installation des bibliothèques" }

Write-Host "4. Job de détection (Ctrl+C pour arrêter)..."
docker compose -f "$compose" exec ed-pyspark-jupyter spark-submit `
    --conf spark.jars.ivy=/home/jovyan/work/.ivy2 `
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0 `
    /home/jovyan/work/detection_streaming.py
