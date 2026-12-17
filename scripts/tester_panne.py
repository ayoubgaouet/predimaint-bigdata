# -*- coding: utf-8 -*-
"""Test de panne : un service (Logstash ou le broker Kafka) est arrêté pendant que le simulateur envoie.

Déroulé : le simulateur envoie --debit msg/s pendant --duree s ; le service --service est arrêté à
--arret s puis relancé --coupure s plus tard. On mesure :
  * les messages perdus (envoyés − indexés dans Elasticsearch) ;
  * le temps de rétablissement (RTO) : de la relance du service jusqu'au moment où
    Elasticsearch a rattrapé tous les messages envoyés pendant la coupure.
Logstash arrêté : les messages attendent dans Kafka ; Logstash reprend à sa position (groupe de
consommateurs) et l'identifiant de document (topic-partition-offset) évite les doublons.
Kafka arrêté : le producteur garde les messages dans sa file locale et les renvoie au redémarrage.
Résultat ajouté à docs/mesures/pannes.csv.

Usage (dossier Mini Projet Big Data, simulateur habituel ARRÊTÉ) :
  simulator\\.venv\\Scripts\\python.exe scripts\\tester_panne.py --service logstash
  simulator\\.venv\\Scripts\\python.exe scripts\\tester_panne.py --service kafka --coupure 30
"""
import argparse
import csv
import json
import re
import subprocess
import sys
import threading
import time
import urllib.request
from datetime import datetime
from pathlib import Path

PROJET = Path(__file__).resolve().parent.parent
COMPOSE = ["docker", "compose", "-f", str(PROJET / "docker-compose.yaml")]


def compte_es():
    try:
        urllib.request.urlopen(urllib.request.Request(
            "http://localhost:9200/predimaint-sensors-*/_refresh", method="POST")).read()
        return json.load(urllib.request.urlopen("http://localhost:9200/predimaint-sensors-*/_count"))["count"]
    except OSError:
        return None


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--service", choices=["logstash", "kafka"], default="logstash")
    p.add_argument("--debit", type=float, default=20)
    p.add_argument("--duree", type=float, default=120)
    p.add_argument("--arret", type=float, default=20, help="seconde de l'arrêt du service")
    p.add_argument("--coupure", type=float, default=60, help="durée de la coupure (s)")
    args = p.parse_args()

    avant = compte_es()
    sortie = {}

    def simuler():
        sortie["texte"] = subprocess.run(
            [sys.executable, "-X", "utf8", str(PROJET / "simulator" / "simulateur.py"),
             "--rate", str(args.debit), "--duree", str(args.duree), "--seed", "7"],
            capture_output=True, text=True, encoding="utf-8").stdout

    t0 = time.time()
    fil = threading.Thread(target=simuler)
    fil.start()
    time.sleep(args.arret)
    subprocess.run(COMPOSE + ["stop", args.service], capture_output=True)
    t_arret = time.time() - t0
    print(f"{args.service} arrêté à t = {t_arret:.0f} s", flush=True)
    pendant = compte_es() - avant
    time.sleep(args.coupure)
    gele = compte_es() - avant
    print(f"Pendant la coupure, documents indexés : {pendant} → {gele} (rien ne doit arriver)", flush=True)
    subprocess.run(COMPOSE + ["start", args.service], capture_output=True)
    t_relance = time.time()
    print(f"{args.service} relancé à t = {t_relance - t0:.0f} s", flush=True)
    fil.join()
    fin = re.search(r"Arrêt : (\d+) messages produits, (\d+) erreurs", sortie.get("texte", ""))
    if not fin:
        sys.exit("Sortie du simulateur inattendue.")
    envoyes = int(fin.group(1))
    # attente du rattrapage complet
    rattrape = None
    while time.time() - t_relance < 900:
        n = compte_es()
        if n is not None and n - avant >= envoyes:
            rattrape = time.time()
            break
        time.sleep(1)
    indexes = compte_es() - avant
    r = {
        "date": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "scenario": f"{args.service} arrêté",
        "debit": args.debit,
        "coupure_s": args.coupure,
        "messages_envoyes": envoyes,
        "messages_indexes": indexes,
        "perdus": envoyes - indexes,
        "doublons": max(0, indexes - envoyes),
        "rattrapage_apres_relance_s": round(rattrape - t_relance, 1) if rattrape else "non",
        "rattrapage_apres_fin_envoi_s": round(rattrape - (t0 + args.duree), 1) if rattrape else "non",
    }
    print(json.dumps(r, ensure_ascii=False), flush=True)
    fichier = PROJET / "docs" / "mesures" / "pannes.csv"
    nouveau = not fichier.exists()
    with open(fichier, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(r))
        if nouveau:
            w.writeheader()
        w.writerow(r)


if __name__ == "__main__":
    main()
