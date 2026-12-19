# Journal de bord : Mini Projet Big Data

Matière Big Data Frameworks & NoSQL. Le journal du volet ERP est dans `../Mini Projet ERP/docs/journal_de_bord.md`.

## Séance S10 : 06/11/2026 · Premier flux Big Data de bout en bout

### Objectif de la séance

Montrer en direct : simulateur → Kafka → Logstash → Elasticsearch → Kibana, avec une panne
injectée qui apparaît dans les données. Cassandra et Redis : séance suivante.

### Ce qui est réalisé

| Élément | Détail |
| --- | --- |
| Environnement | Copie du compose du cours (édition Lab 2, avec Logstash) dans `Mini Projet Big Data/`, projet `predimaint`, versions identiques (ES/Kibana/Logstash 8.17.0, Kafka/ZooKeeper 7.5.0, Kafka UI 0.7.2, Spark 3.3.0). Copie intacte du fichier du cours dans `reference/`. |
| Vérification des services | `scripts/verifier.ps1` : Elasticsearch 8.17.0 (green, 1 nœud), Kibana 8.17.0 *available*, Logstash 8.17.0 (pipeline `sensors`), Kafka UI HTTP 200, Kafka 1 broker, ZooKeeper 3.6.4. |
| Topics | `scripts/creer_topics.ps1` : `sensor.readings` 6 partitions, `maintenance.alerts` 3, `odoo.events` 3, réplication 1. Relançable sans effet de bord (`--if-not-exists`). |
| Simulateur | `simulator/simulateur.py`, Python 3.12, venv, `confluent-kafka 2.6.1`. 20 machines PRESSE-01…POMPE-05, 1 message par machine et par seconde, clé = `machine_id`, valeur = nominal + cycle + bruit, dérive lente (`--derive`), débit (`--rate`), panne en direct depuis un 2e terminal (`--panne … --type surchauffe/vibration/pression`, `--reparer`). |
| Index template | `predimaint-sensors-*` : mapping explicite (keyword, float, date), 1 shard, 0 réplica, `dynamic: false`. |
| Logstash | Pipeline `sensors` : input kafka (codec json), `date` (ts → @timestamp), `mutate` (types), catégorie par conditionnelles, niveau normal/surveillance/critique d'après les seuils d'Odoo, `document_id` = topic-partition-offset. Déclaré dans `pipelines.yml` avec file persistante et DLQ. Syntaxe validée (`-t` : *Configuration OK*). |
| Spark | `spark/moyennes_streaming.py` et notebook : fenêtres d'une minute par machine, watermark 2 min, sortie console toutes les 10 s. Connecteur `org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0`. |
| Documentation | `README.md`, `docs/architecture.md`, `docs/kibana_tableau_de_bord.md`. |

### Résultats des vérifications

| Vérification | Résultat |
| --- | --- |
| Simulateur → Kafka | 20 msg/s, 0 erreur ; messages répartis sur les 6 partitions, une machine reste toujours dans la même partition (clé). |
| Kafka UI | Topic `sensor.readings` visible (6 partitions) ; groupe `logstash-predimaint` STABLE, 2 membres. |
| `_count` Elasticsearch | 10 140 → 10 260 → 10 360 en 12 s (environ 20 documents/s). |
| Retard Logstash (LAG) | 6 à 12 messages par partition, soit moins d'une seconde. |
| Rattrapage | Logstash démarré 7 minutes après le simulateur : les 9 880 messages en attente dans Kafka ont été indexés (aucune perte). |
| Panne COMP-03 surchauffe | Température max par tranche de 5 s : 80,0 → 96,3 → 116,2 → 130,4 → 131,0 °C ; niveau `surveillance` puis `critique` ; visible dans Elasticsearch en moins de 5 s. |
| Fausses alertes au régime normal | Aucune : seule COMP-03 dépasse un seuil sur 15 minutes (requête en 4 ms). |
| Spark Streaming | 11 micro-lots en 100 s, 20 lignes par fenêtre (41 mesures par machine), 0 erreur. |

### Difficultés rencontrées

1. **Logstash absent du compose du cours** trouvé dans `3frameworksbigdata` : l'édition Lab 1 ne
   contient pas Logstash (« non inclus dans cette édition »).
2. **Image `logstash:8.17.0` absente** du PC (environ 1,5 Go à télécharger).
3. **Ports occupés** : 8080 (Kafka UI), puis 8081, puis 8888 (Jupyter) refusés par Docker
   (« Only one usage of each socket address »).
4. **Mémoire** : il ne restait qu'environ 1 Go libre sous Windows avec la pile démarrée.
5. **Cache du connecteur Spark** : le premier `spark-submit` a dépassé 100 s pendant le
   téléchargement de `hadoop-client-runtime`. Le volume prévu pour le cache n'était pas utilisé :
   `docker exec` tourne en root (`/root/.ivy2`), le notebook en `jovyan`.
6. **Avertissement Kafka** sur les noms de topics contenant un point.

### Solutions testées

- Difficulté 1 : recherche dans les dossiers de cours ; le compose avec Logstash 8.17.0 est dans
  `big data framework/Lab2_Logstash_complet.zip`.
- Difficulté 3 : passage de Kafka UI sur 8081 → encore refusé ; `netstat` montrait 8081 libre
  et ce n'était pas une plage réservée par Windows (`netsh … excludedportrange`). Les règles de
  redirection de la VM VirtualBox `mlops-vm` (`VBoxManage showvminfo`) ont donné la vraie liste :
  3000, 5000, 8080, 8081, 8333, 8443, 8888, 9090, 9093, 30080, 2222.
- Difficulté 5 : volume nommé monté sur `/home/jovyan/.ivy2` → écarté (droits root/jovyan
  différents sur un volume nommé).

### Corrections retenues

| Problème | Correction | Justification |
| --- | --- | --- |
| 1 | Base de travail = compose du Lab 2, copié dans `Mini Projet Big Data/` (d'abord `bigdata/`) | C'est le fichier du cours qui contient Logstash 8.17.0 ; le fichier d'origine n'est pas modifié. |
| Mélange avec les labs | `name: predimaint` | Volumes séparés : les données des labs ne sont ni lues ni modifiées. |
| 2 | `docker pull docker.elastic.co/logstash/logstash:8.17.0` | Même version que le cours. |
| 3 | Kafka UI sur **8090**, Jupyter sur **8890** | Ports hors de la liste de la VM ; on ne dépend pas de l'arrêt de la VM le jour de la démo. |
| 4 | Profils `pipeline` (démo) et `spark` (à la demande) ; Jupyter arrêté après les tests | Environ 4 Go pour la démo, Spark seulement si nécessaire. |
| 5 | `spark.jars.ivy=/home/jovyan/work/.ivy2` (dossier du projet, exclu de Git) | Cache commun à root et jovyan, conservé si le conteneur est recréé ; 2e lancement sans téléchargement. |
| 6 | Noms conservés (`sensor.readings`…) | Fixés par le cahier des charges ; aucune collision possible, car aucun topic n'utilise `_`. |
| Création automatique de topics | `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false` | Un producteur lancé trop tôt ne crée pas un topic à 1 partition par erreur. |
| Doublons après une reprise | `document_id` = topic-partition-offset | Relire un message réécrit le même document (idempotence). |

### Choix à justifier devant l'enseignante

- **Kafka entre le simulateur et les traitements** : découplage, relecture après panne,
  plusieurs consommateurs indépendants (Logstash et Spark ont chacun leur groupe).
- **Clé = machine_id** : ordre garanti des mesures d'une machine, répartition sur 6 partitions.
- **Logstash plutôt qu'un script maison** : configuration déclarative, file persistante, DLQ,
  API de supervision (port 9600), vus au Lab 2.
- **Mapping explicite avant l'indexation** : sans template, `machine_id` serait `text` +
  `keyword` et les dates pourraient être mal détectées (Lab 1).
- **Un index par jour, 1 shard, 0 réplica** : un seul nœud (un réplica serait non attribué,
  statut yellow) ; suppression simple des jours anciens.
- **Seuils recopiés dans Logstash** : provisoire, pour colorer le tableau de bord ; ils
  viendront de Redis, synchronisé depuis Odoo, à la séance suivante.
- **Panne « pression » = surpression** : les seuils d'Odoo sont des maxima. Une chute de pression
  (cavitation d'une pompe) demandera un seuil bas dans le modèle `predimaint.sensor.threshold`.

### Reste à faire

- Cassandra (`readings_by_machine`, `aggregates_by_machine`) et Redis (`last:<machine>`, seuils, alertes actives).
- Détection d'anomalies dans Spark (seuils + 3 écarts-types), publication dans `maintenance.alerts`, checkpoint.
- Connecteur `maintenance.alerts` → Odoo (`predimaint.alert.create_from_api`), pipeline Logstash `alerts`.
- Cluster Kafka de 3 brokers (réplication 3) et tests de performance et de panne (sections 10.2 et 10.3).

---

## Séance S10 (suite) : 07/11/2026 · Jeu de données public

### Ce qui est réalisé

- Recherche et téléchargement sur Kaggle du jeu **Microsoft Azure Predictive Maintenance** (zip de 31 Mo, 5 CSV, 80,4 Mo décompressés), prévu par le cahier des charges (section 8.3).
- Exploration et contrôle qualité : 876 100 mesures horaires, 100 machines, année 2015 complète ; 0 valeur manquante, 0 doublon, 0 trou dans la série ; 761 pannes sur 98 machines.
- Script `data_prep/preparer_donnees.py` (bibliothèque standard Python, sans dépendance) : choix de 20 machines, renommage vers les identifiants Odoo, dates ISO 8601 UTC.
- Résultat : 175 220 mesures, 243 pannes, 671 interventions et 878 erreurs pour nos 20 machines ; extrait de 48 h dans `data/echantillon/`.
- Fiche descriptive `docs/donnees.md`.

### Difficultés et corrections retenues

| Difficulté | Correction | Justification |
| --- | --- | --- |
| Téléchargement Kaggle impossible sans compte | Connexion faite par l'étudiant, puis téléchargement | Kaggle exige un compte pour télécharger. |
| Licence « Unknown » sur Kaggle | Données brutes et préparées exclues du dépôt ; seul un extrait de 48 h et le script sont joints | On ne redistribue pas des données dont la licence n'est pas connue ; le script permet de tout régénérer. |
| 100 machines dans le jeu, 20 dans le projet | 4 modèles = 4 catégories ; pour chaque modèle, les 5 machines qui ont le plus de pannes | Correspondance simple à expliquer ; historique le plus riche pour le MTBF. |
| Grandeurs différentes du simulateur | Grandeurs du jeu conservées (tension, rotation, pression, vibration) | Les convertir en température ou en puissance serait inventer des données. |
| Données synthétiques | Signalé dans `docs/donnees.md` et à dire en soutenance | Elles servent à construire la chaîne, pas à conclure sur une vraie usine. |

---

## Séance S16 : dimanche 29/11/2026 · Stockage NoSQL (Cassandra et Redis)

*Travail préparé le 24/11/2026.*

### Objectif

Ajouter les deux bases NoSQL du cahier des charges (section 7.4) et leur modèle de données
(section 7.5) : Cassandra pour les séries temporelles, Redis pour les accès très rapides.

### Ce qui est réalisé

| Élément | Détail |
| --- | --- |
| Services | `cassandra:4.1.7` et `redis:7.4.1` ajoutés au docker-compose (profils `pipeline` et `complet`), versions fixes. |
| Cassandra | Keyspace `predimaint` (réplication 1, un seul nœud) et 4 tables conçues à partir des requêtes : `readings_by_machine`, `aggregates_by_machine`, `health_by_day`, `events_by_machine` (`cassandra/schema.cql`). |
| Redis | Persistance AOF synchronisée chaque seconde ; clés `threshold:<categorie>` (19 seuils) et `machine:<id>` (20 machines) ; clés prévues pour S18 : `last:<id>`, `alerts:active`, canal `alerts` (`redis/STRUCTURES.md`). |
| Chargement des seuils | `redis/charger_seuils.py` : depuis Odoo par XML-RPC (`--odoo`) ou depuis la copie de référence ; aucune bibliothèque à installer (passe par `redis-cli`). |
| Automatisation | `scripts/initialiser_stockage.ps1`, appelé par `scripts/demarrer.ps1` : la pile complète démarre toujours en une commande. |
| Vérification | `scripts/verifier.ps1` contrôle aussi Cassandra et Redis. |

### Résultats des vérifications

| Vérification | Résultat |
| --- | --- |
| Services | 8 services en bonne santé, dont Cassandra 4.1.7 et Redis 7.4.1 (réponse `PONG`). |
| Schéma | `DESCRIBE TABLES` : les 4 tables existent dans `predimaint`. |
| Requête Q1 | 2 mesures écrites pour COMP-03, relues par `WHERE machine_id='COMP-03' AND day='2026-11-24'` dans l'ordre le plus récent d'abord ; mesures de test supprimées ensuite. |
| Redis | `HGETALL threshold:compresseurs` : 10 champs (température 90/105, vibration 4,5/7,1…) ; `HGETALL machine:COMP-03` : compresseurs, Équipe mécanique ; 24 clés. |
| AOF | `appendonly = yes`, `appendfsync = everysec`. |
| Mémoire | Cassandra environ 1 Go, Redis environ 4 Mo. |

### Difficultés rencontrées

1. **Docker Desktop plantait au démarrage** : « initializing Inference manager … remove …\Docker\run\dockerInference: The file cannot be accessed by the system ».
2. Ce fichier est un point de connexion (reparse point) resté d'un arrêt précédent : ni `del` ni `fsutil reparsepoint delete` ne pouvaient le supprimer (« accès refusé »).

### Solutions testées et correction retenue

| Essai | Résultat |
| --- | --- |
| Suppression du fichier (`del /f`) | Refusée |
| `fsutil reparsepoint delete` | Refusée (erreur 1920) |
| **Renommer le dossier `Docker\run`** | **Accepté** : Docker recrée un dossier neuf et démarre normalement |

### Choix à justifier

- **Clé de partition `(machine_id, day)`** : une partition contient au plus une journée d'une machine
  (86 400 mesures à 1 mesure/s) ; elle ne grossit pas sans fin, et la requête « mesures d'une machine
  sur une journée » lit une seule partition.
- **Une table par requête** : en NoSQL orienté colonnes, on duplique les données pour que chaque
  lecture soit directe, au lieu de faire des jointures (que Cassandra ne propose pas).
- **Réplication 1** : un seul nœud pour l'instant ; passage à 3 nœuds et `QUORUM` prévu pour les tests de panne.
- **Redis en AOF chaque seconde** : au plus environ une seconde d'écritures perdue en cas d'arrêt brutal.
- **Seuils copiés d'Odoo vers Redis** : Spark les lira en moins d'une milliseconde, sans interroger Odoo à chaque mesure.

### Prochaine étape (S17, même jour)

Charger l'historique Kaggle préparé (175 220 mesures, 243 pannes, 671 interventions, 878 erreurs)
dans `readings_by_machine` et `events_by_machine`, puis interroger une machine et une journée.

---

## Séance S17 : dimanche 29/11/2026 · Historique Kaggle chargé dans Cassandra

### Objectif

Charger l'historique préparé du jeu Azure PdM dans Cassandra et l'interroger par machine et par
journée (requête Q1) et par machine (requête Q4).

### Ce qui est réalisé

| Élément | Détail |
| --- | --- |
| Script | `cassandra/charger_historique.py` : convertit les CSV de `data/prepared/` au format CQL (colonne `day` ajoutée, dates `AAAA-MM-JJ hh:mm:ss+0000`), puis lance `COPY ... FROM` avec `cqlsh`. Option `--echantillon` pour l'extrait de 48 h versionné. Aucune bibliothèque à installer. |
| Correspondance | `pressure` → `pression`, `vibration`, `volt`, `rotate` ; `source = 'azure_pdm'`. Pannes, interventions et erreurs → `events_by_machine` (`event_type` = `panne`, `maintenance`, `erreur`). |
| Idempotence | La clé primaire identifie chaque ligne : relancer le chargement réécrit les mêmes lignes, sans doublon. |
| Démonstration | `cassandra/demo_s17.cql` : 4 requêtes (journée d'une machine, plage horaire, historique d'une machine, événements d'un mois). |

### Résultats des vérifications

| Vérification | Résultat |
| --- | --- |
| Mesures | **175 220 lignes** importées en **10 s** (environ 17 500 lignes/s), 0 rejetée ; `count(*)` = 175 220. |
| Événements | **1 792 lignes** (243 pannes + 671 interventions + 878 erreurs), 0 rejetée ; `count(*)` = 1 792. |
| Q1 | COMP-03 le 01/04/2015 : 24 mesures horaires, les plus récentes d'abord. `TRACING ON` : « single-partition query », réponse en **4 à 7,5 ms** (3 essais). |
| Q4 | COMP-03 : 12 pannes en 2015 ; en avril, `error1` le 01/04 puis panne `comp1` le 02/04 à 06:00. |

### Difficultés rencontrées

1. Docker Desktop refusait à nouveau de démarrer : même erreur qu'en S16 sur `Docker\run\dockerInference`.
2. Après correction, une seconde erreur du même type : `docker-secrets-engine\engine.sock`
   (« The file cannot be accessed by the system »).
3. Sous Git Bash, le chemin `/schema/demo_s17.cql` passé à `docker compose exec` était converti en
   chemin Windows (`C:/Program Files/Git/schema/...`).

### Solutions testées et corrections retenues

| Problème | Correction |
| --- | --- |
| 1 et 2 | Fermer Docker, renommer `%LOCALAPPDATA%\Docker\run` puis `%LOCALAPPDATA%\docker-secrets-engine` (fichiers de socket restés d'un arrêt brutal) ; Docker recrée des dossiers neufs et démarre (29.1.3). |
| 3 | Lancer les commandes depuis PowerShell (aucune conversion), ou préfixer par `MSYS_NO_PATHCONV=1` sous Git Bash. |

### Choix à justifier

- **`COPY` de cqlsh plutôt qu'un programme** : outil fourni avec Cassandra, parallélisé (11 processus),
  qui écrit par lots ; 17 500 lignes/s suffisent largement pour 175 220 lignes.
- **Même table pour l'historique et le simulateur** : la colonne `source` les distingue ; les grandeurs
  absentes d'une source restent vides, ce qui ne coûte rien dans Cassandra.
- **Partition `(machine_id, day)`** : la journée d'une machine se lit en une seule partition
  (confirmé par la trace), quel que soit le volume total.

### Prochaine étape (S18, mercredi 02/12)

Spark Structured Streaming : détection d'anomalies (seuils lus dans Redis), écriture dans Cassandra et
Redis, publication des alertes dans `maintenance.alerts`, point de reprise.

---

## Séance du 12/12/2026 · Spark Structured Streaming : détection d'anomalies

### Ce qui est réalisé

| Élément | Détail |
| --- | --- |
| Job | `spark/detection_streaming.py`, lancé par `scripts/lancer_detection.ps1`. Micro-lot toutes les 5 s sur le topic `sensor.readings`. |
| Règle 1 : seuil | Mesures mises à plat dans Spark (`stack`, une ligne par machine × grandeur), jointure avec les seuils lus dans Redis (`threshold:<categorie>`, copiés d'Odoo, table diffusée avec `broadcast`) : surveillance ou critique. Un seuil modifié s'applique au lot suivant. |
| Règle 2 : écart de 3 sigma | Moyenne et variance mobiles exponentielles par machine et par grandeur, gardées dans Redis (`stats:<machine>`). Une **hausse** de plus de 3 écarts-types déclenche une alerte de surveillance (après 60 mesures). |
| Sorties | Cassandra : `readings_by_machine` (mesures brutes) et nouvelle table `alerts_by_machine`. Redis : `last:<machine>`, `alerts:active`, `alert:<id>`, canal `alerts`. Kafka : topic `maintenance.alerts`, clé = machine, message au format attendu par Odoo (`sensor_ref`, `measure_type`, `value`, `threshold`, `severity`, `alert_date`). |
| Anti-doublon | Clé Redis `cooldown:<machine>:<grandeur>:<gravité>` avec expiration de 60 s : une machine en panne n'envoie pas une alerte par seconde. |
| Point de reprise | `spark/checkpoints/detection` : après un arrêt volontaire du job, il a repris au lot 16 et a traité les mesures reçues pendant l'arrêt (aucune perte). |

### Mesures

| Test | Résultat |
| --- | --- |
| Panne « vibration » injectée sur POMPE-02 à 08:19:46 (UTC) | 1re alerte (écart de 3 sigma) publiée à 08:19:56, soit **10 s** ; alerte **critique** (seuil 4,5 mm/s dépassé) publiée à 08:20:06, soit **20 s** (la panne monte progressivement). |
| Délai entre la mesure et la publication de l'alerte | Environ **8 s** (intervalle de 5 s + traitement du lot). |
| Panne « surchauffe » sur COMP-03 | Alerte critique à 105,2 °C (seuil 105 °C), présente dans Kafka, Redis et Cassandra. |
| Fonctionnement normal, 3 minutes, 20 machines | **0 fausse alerte** après réglage de la règle 2. |

### Difficultés et corrections

| Problème | Correction |
| --- | --- |
| Docker ne démarrait plus : « Virtual Machine Platform not enabled » ; WSL2 non pris en charge. | Activation du composant Windows « Plateforme d'ordinateur virtuel » (`dism /enable-feature /featurename:VirtualMachinePlatform`, droits administrateur) puis redémarrage. |
| Première version de la règle 2 : fausses alertes sur des machines normales, y compris pour des valeurs **plus basses** que d'habitude. | Écart vers le haut seulement ; moyenne mobile plus lente (α = 0,02, environ 100 s, soit un cycle de production complet) ; pas de règle 2 avant 60 mesures. |
| Les premiers lots duraient 8 à 11 s pour un intervalle de 5 s (démarrage de la JVM). | Le lot est gardé en mémoire (`persist`) car il est lu deux fois ; les lots suivants restent sous 5 s. |
| Bibliothèques Python absentes de l'image Spark. | `pip install redis==5.0.8 cassandra-driver==3.29.2` (versions fixes) dans le script de lancement. |

### Choix à justifier

- **`foreachBatch`** : un même lot doit aller vers trois systèmes (Cassandra, Redis, Kafka) ; chaque lot est traité une fois, et le point de reprise garantit qu'aucun lot n'est perdu.
- **Seuils dans Redis plutôt qu'écrits dans le code** : le responsable les modifie dans Odoo, sans redémarrer Spark.
- **Deux règles complémentaires** : le seuil détecte une valeur dangereuse ; l'écart de 3 sigma détecte une dérive inhabituelle plus tôt (10 s avant le seuil dans le test POMPE-02).

### Prochaine étape

Connecteur `maintenance.alerts` → Odoo (XML-RPC) : une panne injectée doit créer une demande prédictive dans Odoo.

## Séance du 12/12/2026 (suite) · Tableau de bord Kibana et connecteur Kafka → Odoo

### Ce qui est réalisé

| Élément | Détail |
| --- | --- |
| Tableau de bord Kibana | « PrediMaint – surveillance des machines » : température moyenne par machine (courbes, 10 s) et tableau des machines au-dessus du seuil ; 15 dernières minutes, rafraîchi toutes les 5 s. Export `kibana/tableau_de_bord_predimaint.ndjson`. |
| Connecteur | `connecteur/connecteur_odoo.py` : consommateur Kafka (groupe `predimaint-connecteur-odoo`) du topic `maintenance.alerts` ; appel XML-RPC `predimaint.alert.create_from_api` ; seuls les champs acceptés par Odoo sont envoyés. |
| Aucune perte | Validation manuelle de la position Kafka (`enable.auto.commit = false`), **après** la réponse d'Odoo. |
| Nouvelle tentative | Odoo injoignable : le même message est renvoyé après 2, 4, 8, 16, 30 s… puis reconnexion automatique. |
| Message refusé | Erreur métier renvoyée par Odoo (machine ou grandeur inconnue) : écrit dans `connecteur/rejets.jsonl` avec la raison, puis message suivant. |
| Journal | `connecteur/connecteur.log` : machine, grandeur, valeur, gravité, alerte Odoo créée, demande créée ou existante, délai depuis la mesure. |

### Mesures

| Test | Résultat |
| --- | --- |
| Panne « surchauffe » sur PRESSE-02 injectée à 11:04:46 (UTC) | Alerte de surveillance ALR0016 dans Odoo, puis alerte **critique** ALR0017 et **demande prédictive #4 créée** à 11:05:04, soit **18 s** après l'injection. |
| Délai entre la mesure et l'alerte dans Odoo | **6,4 s** (critique) et 8,5 s (surveillance) : objectif de moins de 10 s atteint. |
| Odoo arrêté pendant environ 1 minute | 4 nouvelles tentatives (2, 4, 8, 16 s) ; au redémarrage, l'alerte en attente (ALR0019) est créée et rattachée à la demande #4 déjà ouverte : **aucune perte, pas de demande en double**. |

### Choix à justifier

- **Connecteur séparé de Spark** : si Odoo est lent ou arrêté, la détection continue ; les alertes attendent dans Kafka.
- **XML-RPC et `create_from_api`** : l'API externe standard d'Odoo ; les règles métier (gravité, demande ou rattachement) restent dans Odoo.
- **Une seule demande par machine** : les alertes suivantes sont rattachées à la demande ouverte (pas de doublons pour le responsable).

### Limites

- Livraison « au moins une fois » : si le connecteur s'arrête entre la réponse d'Odoo et la validation Kafka, l'alerte peut être créée deux fois (la demande, elle, n'est pas dupliquée).
- Le cas « message refusé » n'a pas encore été testé avec un vrai message invalide.
- Le pipeline Logstash `alerts` (alertes dans Elasticsearch) n'est pas encore fait.

## Séance du 17/12/2026 · Tests de montée en charge et de panne

Pile complète sur un seul PC (Docker Desktop, 32 Go de mémoire) : un broker Kafka, un nœud Elasticsearch,
Logstash avec 2 workers et des lots de 250 messages.

### Montée en charge (`scripts/mesurer_debit.py`, résultats bruts `docs/mesures/debit.csv`)

Le simulateur envoie pendant 30 s ; le script compte les messages produits et attend qu'ils soient tous
indexés dans Elasticsearch.

| Débit demandé | Messages produits | Débit Kafka réel | Débit d'indexation | Retard après la fin de l'envoi | Pertes |
| --- | --- | --- | --- | --- | --- |
| 1 000 msg/s | 29 520 | 973 msg/s | 857 msg/s | 4,1 s | 0 |
| 5 000 msg/s | 146 260 | 4 829 msg/s | 4 254 msg/s | 4,1 s | 0 |
| 10 000 msg/s | 271 320 | 8 941 msg/s | 5 460 msg/s | 19,4 s | 0 |

- Jusqu'à 5 000 msg/s (objectif du cahier des charges), la chaîne suit le flux : environ 4 s de retard,
  dû au rafraîchissement d'Elasticsearch et aux lots de Logstash.
- À 10 000 msg/s demandés, le simulateur plafonne vers 8 900 msg/s sur ce PC et Logstash indexe environ
  5 500 msg/s : le retard monte pendant l'envoi puis se résorbe en 19 s.
- Aucune perte. Ces chiffres valent pour un seul PC qui fait aussi tourner le simulateur.

### Tests de panne (`scripts/tester_panne.py`, résultats bruts `docs/mesures/pannes.csv`)

Envoi de 2 400 messages (20 msg/s pendant 120 s), un service arrêté pendant l'envoi.

| Scénario | Pendant la coupure | Rétablissement (relance → tout indexé) | Pertes | Doublons |
| --- | --- | --- | --- | --- |
| Logstash arrêté 60 s | Rien n'est indexé ; les messages attendent dans Kafka | 37,1 s (démarrage de la JVM compris) | 0 | 0 |
| Broker Kafka arrêté 30 s | Le simulateur garde les messages dans sa file locale | 63,0 s | 0 | 0 |

- Pas de doublon grâce à l'identifiant de document `topic-partition-offset` dans Logstash.
- Avec un seul broker, l'arrêt de Kafka interrompt le service : un cluster de 3 brokers serait nécessaire
  pour continuer pendant la panne (non réalisé, mémoire du PC).

### Difficultés et corrections

| Problème | Correction |
| --- | --- |
| Le script `demarrer.ps1` s'arrêtait si on redirigeait les messages de Docker (`2>&1`) : PowerShell les prend pour des erreurs. | Lancer le script sans redirection. |
| Compter les documents juste après l'envoi donnait un chiffre trop bas. | Appel de `_refresh` sur les index avant chaque comptage. |


## Séance du 19/12/2026 · Spark batch et temps de réponse NoSQL

### Ce qui est réalisé

| Élément | Détail |
| --- | --- |
| Job batch | `spark/batch_indicateurs.py`, lancé par `scripts/lancer_batch.ps1` (une fois, ou toutes les N minutes avec `-Intervalle`). Lecture de Cassandra avec le connecteur Spark-Cassandra `3.3.0` (version fixe, gardé en cache dans `spark/.ivy2`). |
| Entrées | `readings_by_machine` (historique Azure PdM, mesures horaires 2015), `events_by_machine` (pannes, interventions, erreurs), `alerts_by_machine` (alertes temps réel). |
| Indicateurs | Heures observées (nombre de mesures horaires) ; pannes (horodatages distincts) ; **MTBF** = heures observées / pannes ; **disponibilité** = MTBF / (MTBF + MTTR) avec un **MTTR supposé de 8 h** (le jeu ne donne pas la durée des réparations ; paramètre `--mttr-heures`) ; **score de santé** = 100 − 15 × pannes des 90 derniers jours − 2 × erreurs des 30 derniers jours − 5 × alertes critiques temps réel, borné entre 0 et 100. |
| Sorties | Cassandra `health_by_day` (une ligne par machine pour le jour du calcul) ; `spark/resultats/sante_<date>.json` ; fiches équipement d'Odoo (score, MTBF capteurs, disponibilité) par `connecteur/envoyer_sante_odoo.py`. |
| Temps de réponse NoSQL | `scripts/mesurer_nosql.py` : 2 000 appels successifs par opération, résultats dans `docs/mesures/nosql.csv`. |

### Mesures

| Test | Résultat |
| --- | --- |
| Job batch complet | 175 220 mesures, 1 792 événements et 201 alertes lus ; 20 machines calculées. Durée totale **19 à 20 s** : démarrage de Spark 4 s, lecture Cassandra 12 s, calcul 3 s, écriture 0,5 s. |
| Exemples | PRESSE-05 : 19 pannes, MTBF 461 h, disponibilité 98,3 % ; CONV-02 : 8 pannes, MTBF 1 095 h, disponibilité 99,3 %. |
| Odoo | 20 fiches équipement mises à jour (score, MTBF, disponibilité). |

| Opération (un client, 2 000 appels) | Moyenne | Médiane | p95 | p99 |
| --- | --- | --- | --- | --- |
| Cassandra, écriture (INSERT préparé) | 1,64 ms | 1,56 ms | 2,15 ms | 2,42 ms |
| Cassandra, lecture Q1 (journée d'une machine, 24 lignes) | 2,48 ms | 2,15 ms | 3,25 ms | 4,62 ms |
| Redis, écriture (HSET) | 0,32 ms | 0,30 ms | 0,45 ms | 0,53 ms |
| Redis, lecture (HGETALL des seuils) | 0,23 ms | 0,21 ms | 0,37 ms | 0,47 ms |

Redis répond environ 5 fois (écriture) à 10 fois (lecture) plus vite que Cassandra : c'est pourquoi les seuils, lus à chaque micro-lot,
et les dernières valeurs sont dans Redis, et l'historique dans Cassandra.

### Difficultés et corrections

| Problème | Correction |
| --- | --- |
| Lancé depuis Git Bash, `spark-submit` recevait un chemin Windows (`C:/Program Files/Git/home/...`) : « basedir must be absolute ». | Variable `MSYS_NO_PATHCONV=1` sous Git Bash ; le script PowerShell `lancer_batch.ps1` n'a pas ce problème. |
| Sous PowerShell, les journaux de Spark (sortie d'erreur) arrêtaient le script en mode `Stop`. | Mode `Continue` le temps de l'appel, puis contrôle du code de retour. |
| Odoo injoignable depuis le conteneur Spark (Odoo écoute sur la machine Windows). | Le job écrit un fichier de résultats ; un script Windows l'envoie à Odoo par XML-RPC. |

### Choix à justifier

- **Connecteur Spark-Cassandra** plutôt qu'une lecture par le pilote Python : Spark lit les partitions en parallèle et garde l'API DataFrame, comme le job de streaming.
- **MTTR en paramètre** : le jeu de données ne donne pas la durée des réparations ; plutôt que d'inventer une valeur cachée, l'hypothèse est visible et modifiable.
- **Même moteur pour le batch et le flux** : Spark, ce qui limite la duplication de logique reprochée à l'architecture Lambda.
