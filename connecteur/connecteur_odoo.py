# -*- coding: utf-8 -*-
"""Connecteur Kafka → Odoo : chaque alerte du topic maintenance.alerts devient une alerte Odoo.

Chaîne complète : simulateur → Kafka (sensor.readings) → Spark (détection) → Kafka
(maintenance.alerts) → **ce connecteur** → Odoo (predimaint.alert.create_from_api, XML-RPC).
Dans Odoo, une alerte « critique » crée une demande de maintenance prédictive (ou est rattachée
à la demande déjà ouverte de la machine).

Garanties :
  * Ordre et aucune perte : la position dans Kafka (offset) n'est validée qu'APRÈS la réponse
    d'Odoo. Si le connecteur s'arrête, il reprend au premier message non traité.
  * Nouvelle tentative : si Odoo est indisponible, le même message est renvoyé avec une attente
    croissante (2, 4, 8… jusqu'à 30 s), sans limite : rien n'est perdu pendant la coupure.
  * Message refusé par Odoo (machine inconnue, grandeur inconnue…) : il est écrit dans
    connecteur/rejets.jsonl avec la raison, puis le connecteur passe au suivant.
  * Journal : console + connecteur/connecteur.log, avec le délai entre la mesure et l'alerte Odoo.

Paramètres Odoo (variables d'environnement, aucun mot de passe dans le dépôt) :
  ODOO_URL (défaut http://localhost:8070), ODOO_DB (predimaint), ODOO_USER (admin),
  ODOO_KEY : clé d'API ou mot de passe ; demandé au clavier s'il est absent.

Usage (dossier Mini Projet Big Data, environnement du simulateur qui contient confluent-kafka) :
  simulator\\.venv\\Scripts\\python.exe connecteur\\connecteur_odoo.py
  simulator\\.venv\\Scripts\\python.exe connecteur\\connecteur_odoo.py --depuis-debut
"""
import argparse
import getpass
import json
import logging
import os
import socket
import sys
import time
import xmlrpc.client
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer, KafkaException

ICI = Path(__file__).resolve().parent
CHAMPS_ODOO = ("sensor_ref", "measure_type", "value", "threshold", "severity", "alert_date")

log = logging.getLogger("connecteur")


def configurer_journal():
    log.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s %(levelname)-7s %(message)s", "%Y-%m-%d %H:%M:%S")
    for h in (logging.StreamHandler(sys.stdout), logging.FileHandler(ICI / "connecteur.log", encoding="utf-8")):
        h.setFormatter(fmt)
        log.addHandler(h)


class Odoo:
    """Connexion XML-RPC à Odoo, rétablie automatiquement après une coupure."""

    def __init__(self):
        self.url = os.environ.get("ODOO_URL", "http://localhost:8070")
        self.db = os.environ.get("ODOO_DB", "predimaint")
        self.user = os.environ.get("ODOO_USER", "admin")
        self.key = os.environ.get("ODOO_KEY") or getpass.getpass(f"Mot de passe ou clé d'API de {self.user} : ")
        self.uid = None

    def connecter(self):
        common = xmlrpc.client.ServerProxy(f"{self.url}/xmlrpc/2/common", allow_none=True)
        self.uid = common.authenticate(self.db, self.user, self.key, {})
        if not self.uid:
            sys.exit("Authentification Odoo refusée : vérifiez ODOO_USER et ODOO_KEY.")
        self.models = xmlrpc.client.ServerProxy(f"{self.url}/xmlrpc/2/object", allow_none=True)
        log.info("Connecté à Odoo %s (base %s, utilisateur %s)", self.url, self.db, self.user)

    def creer_alerte(self, vals):
        if self.uid is None:
            self.connecter()
        return self.models.execute_kw(self.db, self.uid, self.key, "predimaint.alert", "create_from_api", [vals])


def vers_odoo(message):
    """Garde les seuls champs acceptés par create_from_api (Odoo refuse les autres)."""
    return {k: message[k] for k in CHAMPS_ODOO if message.get(k) is not None}


def delai_depuis_mesure(alert_date):
    """Secondes entre la mesure (alert_date, UTC) et maintenant."""
    try:
        t = datetime.strptime(alert_date[:19].replace("T", " "), "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
        return (datetime.now(timezone.utc) - t).total_seconds()
    except (TypeError, ValueError):
        return None


def rejeter(message, raison):
    with open(ICI / "rejets.jsonl", "a", encoding="utf-8") as f:
        f.write(json.dumps({"recu_le": datetime.now(timezone.utc).isoformat(), "raison": raison,
                            "message": message}, ensure_ascii=False) + "\n")


def traiter(odoo, message):
    """Envoie une alerte à Odoo ; réessaie tant qu'Odoo est injoignable. Retourne la réponse ou None."""
    vals = vers_odoo(message)
    attente = 2
    while True:
        try:
            return odoo.creer_alerte(vals)
        except xmlrpc.client.Fault as e:
            # Odoo a répondu mais refuse le message : inutile de réessayer.
            raison = e.faultString.strip().splitlines()[-1]
            log.warning("REJET  %s %s : %s", message.get("sensor_ref"), message.get("measure_type"), raison)
            rejeter(message, raison)
            return None
        except (OSError, socket.error, xmlrpc.client.ProtocolError) as e:
            log.warning("Odoo injoignable (%s) : nouvelle tentative dans %d s", e.__class__.__name__, attente)
            odoo.uid = None
            time.sleep(attente)
            attente = min(attente * 2, 30)


def main():
    p = argparse.ArgumentParser(description="Connecteur Kafka maintenance.alerts → Odoo")
    p.add_argument("--bootstrap", default="localhost:29092", help="Kafka vu depuis Windows")
    p.add_argument("--topic", default="maintenance.alerts")
    p.add_argument("--groupe", default="predimaint-connecteur-odoo", help="groupe de consommateurs Kafka")
    p.add_argument("--depuis-debut", action="store_true",
                   help="au premier lancement du groupe, lire aussi les anciennes alertes du topic")
    args = p.parse_args()

    configurer_journal()
    odoo = Odoo()
    odoo.connecter()

    consommateur = Consumer({
        "bootstrap.servers": args.bootstrap,
        "group.id": args.groupe,
        "enable.auto.commit": False,          # validation manuelle, après la réponse d'Odoo
        "auto.offset.reset": "earliest" if args.depuis_debut else "latest",
    })
    consommateur.subscribe([args.topic])
    log.info("En écoute sur %s / %s (groupe %s). Ctrl+C pour arrêter.", args.bootstrap, args.topic, args.groupe)

    try:
        while True:
            msg = consommateur.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                log.error("Erreur Kafka : %s", msg.error())
                continue
            try:
                message = json.loads(msg.value())
            except (TypeError, ValueError):
                log.warning("REJET  message illisible (partition %d, offset %d)", msg.partition(), msg.offset())
                rejeter(msg.value().decode("utf-8", "replace"), "JSON invalide")
                consommateur.commit(message=msg, asynchronous=False)
                continue

            reponse = traiter(odoo, message)
            if reponse:
                delai = delai_depuis_mesure(message.get("alert_date"))
                demande = (f"demande #{reponse['request_id']} {'créée' if reponse['request_created'] else 'existante'}"
                           if reponse.get("request_id") else "pas de demande")
                log.info("OK     %-9s %-12s %7s  %-12s → %s, %s%s",
                         message.get("sensor_ref"), message.get("measure_type"), message.get("value"),
                         reponse["severity"], reponse["alert_name"], demande,
                         f"  (délai depuis la mesure : {delai:.1f} s)" if delai is not None else "")
            consommateur.commit(message=msg, asynchronous=False)
    except KeyboardInterrupt:
        log.info("Arrêt demandé.")
    except KafkaException as e:
        log.error("Erreur Kafka : %s", e)
    finally:
        consommateur.close()


if __name__ == "__main__":
    main()
