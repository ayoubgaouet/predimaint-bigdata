# -*- coding: utf-8 -*-
"""Spark batch : indicateurs de maintenance calculés sur l'historique (chemin lent de l'architecture Lambda).

Chaîne : Cassandra (historique) -> Spark batch -> Cassandra (health_by_day) + fichier de résultats -> Odoo

Lit dans Cassandra, avec le connecteur Spark-Cassandra :
  * readings_by_machine (source 'azure_pdm') : une mesure par heure et par machine sur l'année 2015 ;
  * events_by_machine : pannes, interventions et erreurs datées ;
  * alerts_by_machine : alertes détectées en temps réel par le job de streaming.

Calcule pour chaque machine (conventions écrites dans le rapport, chapitre « Résultats ») :
  * heures observées  = nombre de mesures horaires de l'historique ;
  * pannes            = nombre d'horodatages distincts de panne (plusieurs composants peuvent lâcher en même temps) ;
  * MTBF (h)          = heures observées / pannes ;
  * disponibilité (%) = MTBF / (MTBF + MTTR) ; le jeu de données ne donne pas la durée des réparations :
                        le MTTR est une HYPOTHÈSE passée en paramètre (--mttr-heures, 8 h par défaut) ;
  * score de santé    = 100 - 15 x pannes des 90 derniers jours - 2 x erreurs des 30 derniers jours
                        - 5 x alertes critiques temps réel, borné entre 0 et 100
                        (« derniers jours » : avant la fin de l'historique).

Écrit le résultat dans Cassandra (health_by_day, une ligne par machine pour le jour du calcul) et dans
spark/resultats/sante_<date>.json, lu ensuite par connecteur/envoyer_sante_odoo.py pour mettre à jour
les fiches équipement d'Odoo.

Lancement : scripts\\lancer_batch.ps1 (une fois, ou toutes les N minutes avec -Intervalle).
"""
import argparse
import json
import os
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

p = argparse.ArgumentParser()
p.add_argument("--mttr-heures", type=float, default=8.0,
               help="hypothèse de durée moyenne d'une réparation (absente du jeu de données)")
args = p.parse_args()

KEYSPACE = "predimaint"
SORTIE = "/home/jovyan/work/resultats"

t0 = time.time()
spark = (SparkSession.builder
         .appName("predimaint-batch-indicateurs")
         .config("spark.cassandra.connection.host", "cassandra")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")
t_demarrage = time.time() - t0


def table(nom):
    return spark.read.format("org.apache.spark.sql.cassandra").options(keyspace=KEYSPACE, table=nom).load()


# ---------------------------------------------------------------- 1. Lecture de l'historique
t1 = time.time()
mesures = table("readings_by_machine").where(F.col("source") == "azure_pdm").select("machine_id", "ts").cache()
evenements = table("events_by_machine").select("machine_id", "ts", "event_type").cache()
alertes = table("alerts_by_machine").select("machine_id", "severity").cache()
nb_mesures, nb_evenements, nb_alertes = mesures.count(), evenements.count(), alertes.count()
t_lecture = time.time() - t1

# ---------------------------------------------------------------- 2. Calcul des indicateurs
t2 = time.time()
fin_historique = mesures.agg(F.max("ts")).first()[0]

heures = mesures.groupBy("machine_id").agg(F.count("*").alias("heures_observees"))

pannes = (evenements.where(F.col("event_type") == "panne")
          .select("machine_id", "ts").distinct())
nb_pannes = pannes.groupBy("machine_id").agg(
    F.count("*").alias("nb_pannes"),
    F.sum(F.when(F.col("ts") >= F.lit(fin_historique) - F.expr("INTERVAL 90 DAYS"), 1).otherwise(0))
     .alias("pannes_90j"))

# Écart réel entre deux pannes successives (pour information, à côté du MTBF conventionnel).
w = Window.partitionBy("machine_id").orderBy("ts")
ecarts = (pannes.withColumn("precedente", F.lag("ts").over(w))
          .where(F.col("precedente").isNotNull())
          .withColumn("ecart_h", (F.col("ts").cast("long") - F.col("precedente").cast("long")) / 3600)
          .groupBy("machine_id").agg(F.round(F.avg("ecart_h"), 1).alias("ecart_moyen_h")))

erreurs_30j = (evenements.where((F.col("event_type") == "erreur")
                                & (F.col("ts") >= F.lit(fin_historique) - F.expr("INTERVAL 30 DAYS")))
               .groupBy("machine_id").agg(F.count("*").alias("erreurs_30j")))

alertes_par_machine = alertes.groupBy("machine_id").agg(
    F.count("*").alias("nb_alertes"),
    F.sum(F.when(F.col("severity") == "critique", 1).otherwise(0)).alias("alertes_critiques"))

mttr = F.lit(args.mttr_heures)
resultat = (heures
            .join(nb_pannes, "machine_id", "left")
            .join(ecarts, "machine_id", "left")
            .join(erreurs_30j, "machine_id", "left")
            .join(alertes_par_machine, "machine_id", "left")
            .fillna(0, ["nb_pannes", "pannes_90j", "erreurs_30j", "nb_alertes", "alertes_critiques"])
            .withColumn("mtbf_hours",
                        F.when(F.col("nb_pannes") > 0, F.col("heures_observees") / F.col("nb_pannes")))
            .withColumn("availability",
                        F.when(F.col("mtbf_hours").isNotNull(),
                               100 * F.col("mtbf_hours") / (F.col("mtbf_hours") + mttr)).otherwise(F.lit(100.0)))
            .withColumn("health_score",
                        F.greatest(F.lit(0.0), F.least(F.lit(100.0),
                                   100 - 15 * F.col("pannes_90j") - 2 * F.col("erreurs_30j")
                                   - 5 * F.col("alertes_critiques")).cast("double")))
            .orderBy("machine_id")
            .cache())
lignes = resultat.collect()
t_calcul = time.time() - t2

# ---------------------------------------------------------------- 3. Écriture
t3 = time.time()
jour = datetime.now(timezone.utc).date()
(resultat.select(
    F.lit(jour).cast("date").alias("day"), "machine_id",
    F.round("health_score", 1).cast("float").alias("health_score"),
    F.round("mtbf_hours", 1).cast("float").alias("mtbf_hours"),
    F.round("availability", 2).cast("float").alias("availability"),
    F.col("nb_alertes").cast("int").alias("nb_alerts"),
    F.col("nb_pannes").cast("int").alias("nb_failures"))
 .write.format("org.apache.spark.sql.cassandra")
 .options(keyspace=KEYSPACE, table="health_by_day")
 .mode("append").save())

os.makedirs(SORTIE, exist_ok=True)
machines = [{
    "machine_id": l.machine_id,
    "heures_observees": l.heures_observees,
    "nb_pannes": l.nb_pannes,
    "ecart_moyen_entre_pannes_h": l.ecart_moyen_h,
    "mtbf_hours": round(l.mtbf_hours, 1) if l.mtbf_hours is not None else None,
    "availability": round(l.availability, 2),
    "pannes_90j": l.pannes_90j,
    "erreurs_30j": l.erreurs_30j,
    "nb_alertes": l.nb_alertes,
    "alertes_critiques": l.alertes_critiques,
    "health_score": round(l.health_score, 1),
} for l in lignes]
t_ecriture = time.time() - t3

rapport = {
    "calcule_le": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "jour": jour.isoformat(),
    "fin_historique": fin_historique.strftime("%Y-%m-%d %H:%M:%S"),
    "hypothese_mttr_heures": args.mttr_heures,
    "lignes_lues": {"mesures_historique": nb_mesures, "evenements": nb_evenements, "alertes": nb_alertes},
    "durees_s": {"demarrage_spark": round(t_demarrage, 1), "lecture": round(t_lecture, 1),
                 "calcul": round(t_calcul, 1), "ecriture": round(t_ecriture, 1),
                 "total": round(time.time() - t0, 1)},
    "machines": machines,
}
with open(f"{SORTIE}/sante_{jour.isoformat()}.json", "w", encoding="utf-8") as f:
    json.dump(rapport, f, ensure_ascii=False, indent=2)

print(f"Historique jusqu'au {rapport['fin_historique']} ; lignes lues : {rapport['lignes_lues']}")
print(f"{'machine':10} {'heures':>7} {'pannes':>6} {'MTBF h':>8} {'dispo %':>8} {'score':>6}")
for m in machines:
    print(f"{m['machine_id']:10} {m['heures_observees']:>7} {m['nb_pannes']:>6} "
          f"{m['mtbf_hours'] if m['mtbf_hours'] is not None else '-':>8} {m['availability']:>8} {m['health_score']:>6}")
print(f"Durées (s) : {rapport['durees_s']}")
print(f"Écrit : Cassandra {KEYSPACE}.health_by_day (jour {jour}) et {SORTIE}/sante_{jour.isoformat()}.json")
spark.stop()
