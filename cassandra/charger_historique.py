"""Charge l'historique Azure PdM préparé dans Cassandra (séance S17).

Tables remplies (voir cassandra/schema.cql) :
  * readings_by_machine : mesures horaires (vibration, pression, volt, rotate), source 'azure_pdm' ;
  * events_by_machine   : pannes, interventions de maintenance et erreurs.

Principe : le script convertit les CSV de data/prepared/ au format attendu par Cassandra
(colonne `day` ajoutée, dates au format CQL), les écrit dans cassandra/import/ (dossier monté
dans le conteneur sous /schema/import, exclu de Git), puis lance `COPY ... FROM` avec cqlsh.
Aucune bibliothèque à installer : seulement Python et Docker.

Le chargement est idempotent : la clé primaire identifie chaque ligne, un second chargement
réécrit les mêmes lignes au lieu de créer des doublons.

Usage :
    python cassandra/charger_historique.py               # jeu complet (data/prepared/)
    python cassandra/charger_historique.py --echantillon # extrait de 48 h versionné dans Git
"""
import argparse
import csv
import subprocess
import sys
from pathlib import Path

RACINE = Path(__file__).resolve().parent.parent
COMPOSE = RACINE / "docker-compose.yaml"
IMPORT = RACINE / "cassandra" / "import"

# Noms des grandeurs Azure PdM -> colonnes de readings_by_machine
COLONNES_MESURES = {"vibration": "vibration", "pressure": "pression", "volt": "volt", "rotate": "rotate"}

EVENEMENTS = [  # (fichier, type d'événement, colonne du détail)
    ("failures_20_machines.csv", "panne", "composant"),
    ("maint_20_machines.csv", "maintenance", "composant"),
    ("errors_20_machines.csv", "erreur", "erreur"),
]


def ts_cql(ts_iso):
    """'2015-01-01T06:00:00Z' -> ('2015-01-01', '2015-01-01 06:00:00+0000')."""
    jour, heure = ts_iso.rstrip("Z").split("T")
    return jour, f"{jour} {heure}+0000"


def preparer_mesures(source_csv, cible_csv):
    n = 0
    with open(source_csv, newline="", encoding="utf-8") as e, \
            open(cible_csv, "w", newline="", encoding="utf-8") as s:
        lecteur = csv.DictReader(e)
        ecrivain = csv.writer(s)
        ecrivain.writerow(["machine_id", "day", "ts", "source"] + list(COLONNES_MESURES.values()))
        for ligne in lecteur:
            jour, ts = ts_cql(ligne["ts"])
            ecrivain.writerow([ligne["machine_id"], jour, ts, "azure_pdm"]
                              + [ligne[c] for c in COLONNES_MESURES])
            n += 1
    return n


def preparer_evenements(dossier, cible_csv):
    n = 0
    with open(cible_csv, "w", newline="", encoding="utf-8") as s:
        ecrivain = csv.writer(s)
        ecrivain.writerow(["machine_id", "ts", "event_type", "detail", "source"])
        for fichier, type_evt, col in EVENEMENTS:
            chemin = dossier / fichier
            if not chemin.exists():
                continue
            with open(chemin, newline="", encoding="utf-8") as e:
                for ligne in csv.DictReader(e):
                    _, ts = ts_cql(ligne["ts"])
                    ecrivain.writerow([ligne["machine_id"], ts, type_evt, ligne[col], "azure_pdm"])
                    n += 1
    return n


def cqlsh(commande):
    """Exécute une commande CQL dans le conteneur cassandra et renvoie sa sortie."""
    r = subprocess.run(
        ["docker", "compose", "-f", str(COMPOSE), "exec", "-T", "-w", "/tmp", "cassandra",
         "cqlsh", "--request-timeout=120", "-e", commande],
        capture_output=True, text=True, encoding="utf-8", errors="replace")
    if r.returncode != 0:
        sys.exit(f"Erreur cqlsh :\n{r.stderr or r.stdout}")
    return r.stdout


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--echantillon", action="store_true",
                   help="charger l'extrait de 48 h (data/echantillon) au lieu du jeu complet")
    args = p.parse_args()

    if args.echantillon:
        dossier = RACINE / "data" / "echantillon"
        mesures = dossier / "telemetry_echantillon_48h.csv"
    else:
        dossier = RACINE / "data" / "prepared"
        mesures = dossier / "telemetry_20_machines.csv"
    if not mesures.exists():
        sys.exit(f"Fichier introuvable : {mesures}\n"
                 "Lancer d'abord data_prep/preparer_donnees.py, ou utiliser --echantillon.")

    IMPORT.mkdir(exist_ok=True)
    n_mes = preparer_mesures(mesures, IMPORT / "readings.csv")
    n_evt = preparer_evenements(dossier, IMPORT / "events.csv")
    print(f"Fichiers préparés : {n_mes} mesures, {n_evt} événements")

    colonnes = "machine_id, day, ts, source, " + ", ".join(COLONNES_MESURES.values())
    print("Chargement des mesures (environ 1 à 2 minutes pour le jeu complet)...")
    print(cqlsh(f"COPY predimaint.readings_by_machine ({colonnes}) "
                "FROM '/schema/import/readings.csv' WITH HEADER = true AND CHUNKSIZE = 2000"))
    if n_evt:
        print("Chargement des événements...")
        print(cqlsh("COPY predimaint.events_by_machine (machine_id, ts, event_type, detail, source) "
                    "FROM '/schema/import/events.csv' WITH HEADER = true"))


if __name__ == "__main__":
    main()
