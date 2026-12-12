# -*- coding: utf-8 -*-
"""Spark Structured Streaming : détection d'anomalies en temps réel (séance S18).

Chaîne : Kafka sensor.readings -> Spark -> Cassandra + Redis + Kafka maintenance.alerts

Toutes les 5 secondes (micro-lot) :
  1. lit les nouvelles mesures du topic sensor.readings (JSON, une mesure par machine et par seconde) ;
  2. met chaque mesure « à plat » (une ligne par machine x grandeur) ;
  3. règle 1, SEUIL : compare la valeur aux seuils de la catégorie lus dans Redis
     (threshold:<categorie>, copiés depuis Odoo) -> surveillance ou critique ;
  4. règle 2, ÉCART DE 3 SIGMA : compare la valeur à la moyenne mobile de la machine
     (stockée dans Redis, stats:<machine>) ; une hausse de plus de 3 écarts-types = surveillance ;
  5. écrit les mesures brutes et les alertes dans Cassandra (readings_by_machine, alerts_by_machine) ;
  6. écrit les dernières valeurs et les alertes actives dans Redis (last:, alerts:active, alert:, canal alerts) ;
  7. publie chaque alerte dans le topic Kafka maintenance.alerts (lu ensuite par le connecteur Odoo).

Anti-doublon : une même alerte (machine, grandeur, gravité) n'est republiée qu'après 60 s
(clé Redis cooldown:... avec expiration) ; une machine en panne n'envoie donc pas 1 alerte par seconde.

Point de reprise : spark/checkpoints/detection. Si le job s'arrête, il repart du dernier
offset Kafka traité, sans perdre ni retraiter de micro-lot.

Lancement : scripts\\lancer_detection.ps1 (installe les bibliothèques Python puis spark-submit).
"""
import json
import uuid
from datetime import datetime, timezone

import redis
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

KAFKA = "kafka:9092"              # adresses internes au réseau Docker
TOPIC_IN = "sensor.readings"
TOPIC_ALERTES = "maintenance.alerts"
REDIS_HOTE = "redis"
CASSANDRA_HOTE = "cassandra"
CHECKPOINT = "/home/jovyan/work/checkpoints/detection"

GRANDEURS = ["temperature", "vibration", "pression", "puissance_kw", "bruit_db"]
UNITES = {"temperature": "°C", "vibration": "mm/s", "pression": "bar",
          "puissance_kw": "kW", "bruit_db": "dB"}

# Règle 2 : moyenne et variance mobiles exponentielles (EWMA).
ALPHA = 0.02            # poids de la nouvelle mesure : environ les 100 dernières secondes comptent,
                        # soit au moins un cycle de production complet (30 à 120 s selon la machine)
N_MIN = 60              # pas de règle 2 avant 60 mesures (moyenne pas encore fiable)
K_SIGMA = 3.0
DELAI_ANTI_DOUBLON = 60  # secondes

spark = (SparkSession.builder
         .appName("predimaint-detection")
         .config("spark.sql.shuffle.partitions", "6")   # = nombre de partitions du topic
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("machine_id", StringType()),
    StructField("ts", StringType()),
    *[StructField(g, DoubleType()) for g in GRANDEURS],
])

r = redis.Redis(host=REDIS_HOTE, decode_responses=True)
session = Cluster([CASSANDRA_HOTE]).connect("predimaint")
INSERT_MESURE = session.prepare(
    "INSERT INTO readings_by_machine (machine_id, day, ts, source, temperature, vibration, "
    "pression, puissance_kw, bruit_db) VALUES (?, ?, ?, 'simulateur', ?, ?, ?, ?, ?)")
INSERT_ALERTE = session.prepare(
    "INSERT INTO alerts_by_machine (machine_id, day, ts, measure_type, alert_id, value, "
    "threshold, severity, method) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)")


def seuils_depuis_redis():
    """Lit threshold:<categorie> et machine:<id> : un changement de seuil dans Odoo s'applique au lot suivant."""
    seuils = {}
    for cle in r.scan_iter("threshold:*"):
        cat = cle.split(":", 1)[1]
        for champ, val in r.hgetall(cle).items():
            grandeur, niveau = champ.split(":")
            seuils.setdefault((cat, grandeur), {})[niveau] = float(val)
    categories = {cle.split(":", 1)[1]: r.hget(cle, "categorie") for cle in r.scan_iter("machine:*")}
    lignes = [(m, g, s.get("alerte"), s.get("critique"))
              for m, cat in categories.items() for (c, g), s in seuils.items() if c == cat]
    return spark.createDataFrame(lignes, "machine_id string, grandeur string, seuil_alerte double, seuil_critique double")


def traiter_lot(lot, lot_id):
    # Le lot est lu plusieurs fois (détection, mesures brutes) : on le garde en mémoire.
    lot.persist()
    try:
        if not lot.rdd.isEmpty():
            detecter(lot, lot_id)
    finally:
        lot.unpersist()


def detecter(lot, lot_id):
    # --- Étapes 2 et 3 dans Spark : mise à plat, jointure avec les seuils, gravité ---
    a_plat = lot.select("machine_id", "event_time", "ts",
                        F.expr("stack(5, " + ", ".join(f"'{g}', {g}" for g in GRANDEURS)
                               + ") as (grandeur, valeur)")).where("valeur IS NOT NULL")
    seuils = F.broadcast(seuils_depuis_redis())     # petite table copiée sur chaque exécuteur
    evalue = (a_plat.join(seuils, ["machine_id", "grandeur"], "left")
              .withColumn("gravite_seuil",
                          F.when(F.col("valeur") >= F.col("seuil_critique"), "critique")
                           .when(F.col("valeur") >= F.col("seuil_alerte"), "surveillance")))
    lignes = evalue.orderBy("event_time").collect()   # ~100 lignes par lot à 20 msg/s

    # --- Étape 4 : écart de 3 sigma par rapport à la moyenne mobile (état dans Redis) ---
    machines = sorted({l.machine_id for l in lignes})
    pipe = r.pipeline()
    for m in machines:
        pipe.hgetall(f"stats:{m}")
    stats = dict(zip(machines, pipe.execute()))
    alertes = []
    for l in lignes:
        st = stats[l.machine_id]
        n = int(st.get(f"{l.grandeur}:n", 0))
        moy = float(st.get(f"{l.grandeur}:moy", l.valeur))
        var = float(st.get(f"{l.grandeur}:var", 0.0))
        ecart_type = var ** 0.5
        if l.gravite_seuil:
            seuil = l.seuil_critique if l.gravite_seuil == "critique" else l.seuil_alerte
            alertes.append((l, l.gravite_seuil, "seuil", seuil))
        # Écart vers le haut seulement : une valeur plus basse que d'habitude n'annonce pas une panne.
        elif n >= N_MIN and ecart_type > 0 and l.valeur - moy > K_SIGMA * ecart_type:
            alertes.append((l, "surveillance", "ecart_3_sigma", round(moy + K_SIGMA * ecart_type, 2)))
        # mise à jour EWMA
        diff = l.valeur - moy
        moy = moy + ALPHA * diff
        var = (1 - ALPHA) * (var + ALPHA * diff * diff)
        st.update({f"{l.grandeur}:n": n + 1, f"{l.grandeur}:moy": moy, f"{l.grandeur}:var": var})
    pipe = r.pipeline()
    for m in machines:
        pipe.hset(f"stats:{m}", mapping=stats[m])
    pipe.execute()

    # --- Étape 5 : Cassandra, mesures brutes (une ligne par machine et par seconde) ---
    mesures = lot.collect()
    execute_concurrent_with_args(session, INSERT_MESURE, [
        (m.machine_id, m.event_time.date(), m.event_time, *[m[g] for g in GRANDEURS]) for m in mesures],
        concurrency=32)

    # --- Étape 6 : Redis, dernières valeurs ---
    pipe = r.pipeline()
    for m in mesures:
        pipe.hset(f"last:{m.machine_id}", mapping={"ts": m.ts, **{g: m[g] for g in GRANDEURS if m[g] is not None}})
    pipe.execute()

    # --- Anti-doublon puis publication des alertes ---
    publiees = []
    for l, gravite, methode, seuil in alertes:
        cle = f"cooldown:{l.machine_id}:{l.grandeur}:{gravite}"
        if not r.set(cle, 1, nx=True, ex=DELAI_ANTI_DOUBLON):
            continue
        alerte = {
            "alert_id": uuid.uuid4().hex[:12],
            "sensor_ref": l.machine_id,           # noms attendus par Odoo (create_from_api)
            "measure_type": l.grandeur,
            "value": round(l.valeur, 2),
            "threshold": seuil,
            "severity": gravite,
            "alert_date": l.event_time.strftime("%Y-%m-%d %H:%M:%S"),
            "unit": UNITES[l.grandeur],
            "method": methode,
            "detected_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        }
        publiees.append((l, alerte))
    if not publiees:
        return

    execute_concurrent_with_args(session, INSERT_ALERTE, [
        (l.machine_id, l.event_time.date(), l.event_time, l.grandeur, a["alert_id"], a["value"],
         a["threshold"], a["severity"], a["method"]) for l, a in publiees])
    pipe = r.pipeline()
    for l, a in publiees:
        pipe.hset(f"alert:{a['alert_id']}", mapping={k: v for k, v in a.items() if v is not None})
        pipe.expire(f"alert:{a['alert_id']}", 7 * 24 * 3600)
        pipe.zadd("alerts:active", {a["alert_id"]: l.event_time.timestamp()})
        pipe.publish("alerts", json.dumps(a, ensure_ascii=False))
    pipe.execute()

    # --- Étape 7 : Kafka maintenance.alerts (clé = machine : ordre garanti par machine) ---
    (spark.createDataFrame([(a["sensor_ref"], json.dumps(a, ensure_ascii=False)) for _l, a in publiees],
                           "key string, value string")
     .write.format("kafka")
     .option("kafka.bootstrap.servers", KAFKA)
     .option("topic", TOPIC_ALERTES)
     .save())
    for _l, a in publiees:
        print(f"[lot {lot_id}] ALERTE {a['severity']:12} {a['sensor_ref']:10} {a['measure_type']:12} "
              f"{a['value']:>8} {a['unit']:5} (seuil {a['threshold']}, méthode {a['method']})", flush=True)


mesures = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA)
           .option("subscribe", TOPIC_IN)
           .option("startingOffsets", "latest")
           .option("failOnDataLoss", "false")
           .load()
           .select(F.from_json(F.col("value").cast("string"), schema).alias("m"))
           .select("m.*")
           .withColumn("event_time", F.col("ts").cast("timestamp"))   # temps de l'événement
           .where("machine_id IS NOT NULL AND event_time IS NOT NULL"))

requete = (mesures.writeStream
           .foreachBatch(traiter_lot)
           .option("checkpointLocation", CHECKPOINT)
           .trigger(processingTime="5 seconds")
           .start())
print("Détection démarrée : lecture de sensor.readings, alertes vers maintenance.alerts", flush=True)
requete.awaitTermination()
