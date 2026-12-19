# -*- coding: utf-8 -*-
"""Envoie dans Odoo les indicateurs calculés par le job Spark batch (spark/batch_indicateurs.py).

Lit le dernier fichier spark/resultats/sante_<date>.json et met à jour, pour chaque machine, la fiche
équipement d'Odoo (module predimaint) : score de santé, MTBF capteurs (h) et disponibilité (%).
L'équipement est retrouvé par son identifiant capteur (sensor_ref = identifiant de la machine).

Paramètres Odoo (variables d'environnement, aucun mot de passe dans le dépôt) :
  ODOO_URL (défaut http://localhost:8070), ODOO_DB (predimaint), ODOO_USER (admin), ODOO_KEY.

Usage : python connecteur\\envoyer_sante_odoo.py   (bibliothèque standard uniquement)
"""
import getpass
import json
import os
import sys
import xmlrpc.client
from pathlib import Path

RESULTATS = Path(__file__).resolve().parent.parent / "spark" / "resultats"


def main():
    fichiers = sorted(RESULTATS.glob("sante_*.json"))
    if not fichiers:
        sys.exit(f"Aucun résultat dans {RESULTATS} : lancez d'abord le job batch.")
    rapport = json.loads(fichiers[-1].read_text(encoding="utf-8"))

    url = os.environ.get("ODOO_URL", "http://localhost:8070")
    db = os.environ.get("ODOO_DB", "predimaint")
    user = os.environ.get("ODOO_USER", "admin")
    key = os.environ.get("ODOO_KEY") or getpass.getpass(f"Mot de passe ou clé d'API de {user} : ")
    uid = xmlrpc.client.ServerProxy(f"{url}/xmlrpc/2/common").authenticate(db, user, key, {})
    if not uid:
        sys.exit("Authentification Odoo refusée.")
    odoo = xmlrpc.client.ServerProxy(f"{url}/xmlrpc/2/object", allow_none=True)

    print(f"Résultats du {rapport['jour']} ({fichiers[-1].name}) -> Odoo {url}, base {db}")
    mis_a_jour = 0
    for m in rapport["machines"]:
        ids = odoo.execute_kw(db, uid, key, "maintenance.equipment", "search",
                              [[("sensor_ref", "=", m["machine_id"])]])
        if not ids:
            print(f"  {m['machine_id']:10} : aucun équipement avec cet identifiant capteur, ignoré")
            continue
        valeurs = {"health_score": m["health_score"], "availability_rate": m["availability"]}
        if m["mtbf_hours"] is not None:
            valeurs["pm_mtbf_hours"] = m["mtbf_hours"]
        odoo.execute_kw(db, uid, key, "maintenance.equipment", "write", [ids, valeurs])
        mis_a_jour += 1
        print(f"  {m['machine_id']:10} score {m['health_score']:>5}  MTBF {m['mtbf_hours']} h  "
              f"disponibilité {m['availability']} %")
    print(f"{mis_a_jour} équipement(s) mis à jour dans Odoo.")


if __name__ == "__main__":
    main()
