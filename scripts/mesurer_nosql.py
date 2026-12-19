# -*- coding: utf-8 -*-
"""Temps de réponse en écriture et en lecture de Cassandra et de Redis (opérations du projet).

S'exécute dans le conteneur Spark, sur le réseau Docker (bibliothèques redis et cassandra-driver déjà
installées par lancer_detection.ps1) :
  Get-Content scripts\\mesurer_nosql.py | docker compose exec -T ed-pyspark-jupyter python - > docs\\mesures\\nosql.csv

Pour chaque opération : N appels successifs (un client, sans parallélisme), temps de chaque appel.
  * Cassandra écriture : INSERT préparé dans une table de test (bench_latence, supprimée à la fin) ;
  * Cassandra lecture  : requête Q1 réelle, journée d'une machine de l'historique (une partition, 24 lignes) ;
  * Redis écriture     : HSET d'une clé de test (bench:<i>, supprimées à la fin) ;
  * Redis lecture      : HGETALL threshold:<catégorie>, lu par Spark à chaque micro-lot.
Sortie CSV sur la sortie standard ; résumé lisible sur la sortie d'erreur.
"""
import statistics
import sys
import time
from datetime import date, datetime

import redis
from cassandra.cluster import Cluster

N = 2000


def mesurer(nom, fonction):
    for i in range(50):          # échauffement : connexions et caches
        fonction(i)
    durees = []
    for i in range(N):
        t = time.perf_counter()
        fonction(i)
        durees.append((time.perf_counter() - t) * 1000)
    durees.sort()
    ligne = {
        "operation": nom, "appels": N,
        "moyenne_ms": round(statistics.mean(durees), 3),
        "mediane_ms": round(durees[N // 2], 3),
        "p95_ms": round(durees[int(N * 0.95)], 3),
        "p99_ms": round(durees[int(N * 0.99)], 3),
        "max_ms": round(durees[-1], 3),
        "operations_par_s": round(N / (sum(durees) / 1000)),
    }
    print(f"{nom:28} moyenne {ligne['moyenne_ms']:7.3f} ms  médiane {ligne['mediane_ms']:7.3f}  "
          f"p95 {ligne['p95_ms']:7.3f}  p99 {ligne['p99_ms']:7.3f}  ({ligne['operations_par_s']} op/s)",
          file=sys.stderr)
    return ligne


session = Cluster(["cassandra"]).connect("predimaint")
session.execute("CREATE TABLE IF NOT EXISTS bench_latence (id int PRIMARY KEY, ts timestamp, valeur float)")
ecrire = session.prepare("INSERT INTO bench_latence (id, ts, valeur) VALUES (?, ?, ?)")
lire = session.prepare("SELECT ts, temperature, vibration, volt, rotate FROM readings_by_machine "
                       "WHERE machine_id = ? AND day = ?")
r = redis.Redis(host="redis", decode_responses=True)

resultats = [
    mesurer("cassandra_ecriture_insert", lambda i: session.execute(ecrire, (i, datetime.utcnow(), 42.0))),
    mesurer("cassandra_lecture_q1_jour", lambda i: session.execute(lire, ("COMP-03", date(2015, 3, 15))).all()),
    mesurer("redis_ecriture_hset", lambda i: r.hset(f"bench:{i % 100}", mapping={"ts": i, "temperature": 42.0})),
    mesurer("redis_lecture_hgetall", lambda i: r.hgetall("threshold:compresseurs")),
]
print(f"lignes lues par la requête Q1 : {len(session.execute(lire, ('COMP-03', date(2015, 3, 15))).all())}",
      file=sys.stderr)

# Nettoyage : rien ne reste des données de test.
session.execute("DROP TABLE bench_latence")
r.delete(*[f"bench:{i}" for i in range(100)])

colonnes = list(resultats[0])
print("date," + ",".join(colonnes))
maintenant = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
for l in resultats:
    print(maintenant + "," + ",".join(str(l[c]) for c in colonnes))
