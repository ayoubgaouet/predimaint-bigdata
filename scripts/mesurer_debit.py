# -*- coding: utf-8 -*-
"""Mesure du débit de la chaîne simulateur → Kafka → Logstash → Elasticsearch.

Pour chaque débit demandé, le simulateur envoie pendant --duree secondes ; le script mesure :
  * le débit réellement produit dans Kafka (compté par le simulateur) ;
  * le temps nécessaire pour que TOUS les messages soient indexés dans Elasticsearch,
    donc le débit d'indexation de Logstash ;
  * les messages perdus (envoyés − indexés).
Les résultats sont ajoutés à docs/mesures/debit.csv.

Usage (dossier Mini Projet Big Data, le simulateur habituel doit être ARRÊTÉ) :
  simulator\\.venv\\Scripts\\python.exe scripts\\mesurer_debit.py --debits 1000 5000 10000 --duree 30
"""
import argparse
import csv
import json
import re
import subprocess
import sys
import time
import urllib.request
from datetime import datetime
from pathlib import Path

PROJET = Path(__file__).resolve().parent.parent
ES = "http://localhost:9200/predimaint-sensors-*/_count"


def compte_es():
    urllib.request.urlopen(urllib.request.Request(
        "http://localhost:9200/predimaint-sensors-*/_refresh", method="POST")).read()
    return json.load(urllib.request.urlopen(ES))["count"]


def mesurer(debit, duree, attente_max):
    avant = compte_es()
    t0 = time.time()
    sortie = subprocess.run(
        [sys.executable, "-X", "utf8", str(PROJET / "simulator" / "simulateur.py"),
         "--rate", str(debit), "--duree", str(duree), "--seed", "42"],
        capture_output=True, text=True, encoding="utf-8").stdout
    t_envoi = time.time() - t0
    fin = re.search(r"Arrêt : (\d+) messages produits, (\d+) erreurs", sortie)
    if not fin:
        sys.exit("Sortie du simulateur inattendue :\n" + sortie[-2000:])
    envoyes, erreurs = int(fin.group(1)), [fin.group(2)]
    # attendre que l'indexation rattrape
    dernier, stable_depuis = -1, time.time()
    while time.time() - t0 < duree + attente_max:
        indexes = compte_es() - avant
        if indexes >= envoyes:
            break
        if indexes != dernier:
            dernier, stable_depuis = indexes, time.time()
        elif time.time() - stable_depuis > 20:
            break
        time.sleep(1)
    t_total = time.time() - t0
    indexes = compte_es() - avant
    return {
        "date": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "debit_demande": debit,
        "duree_s": duree,
        "messages_envoyes": envoyes,
        "debit_kafka_reel": round(envoyes / t_envoi, 1),
        "erreurs_kafka": erreurs[-1] if erreurs else "0",
        "messages_indexes": indexes,
        "perdus": envoyes - indexes,
        "temps_indexation_s": round(t_total, 1),
        "debit_indexation": round(indexes / t_total, 1),
        "retard_fin_s": round(max(0.0, t_total - t_envoi), 1),
    }


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--debits", type=float, nargs="+", default=[1000, 5000, 10000])
    p.add_argument("--duree", type=float, default=30)
    p.add_argument("--attente-max", type=float, default=600, help="attente max de l'indexation (s)")
    args = p.parse_args()
    fichier = PROJET / "docs" / "mesures" / "debit.csv"
    fichier.parent.mkdir(parents=True, exist_ok=True)
    nouveau = not fichier.exists()
    with open(fichier, "a", newline="", encoding="utf-8") as f:
        for debit in args.debits:
            r = mesurer(debit, args.duree, args.attente_max)
            print(json.dumps(r, ensure_ascii=False), flush=True)
            w = csv.DictWriter(f, fieldnames=list(r))
            if nouveau:
                w.writeheader()
                nouveau = False
            w.writerow(r)
            f.flush()
            time.sleep(10)


if __name__ == "__main__":
    main()
