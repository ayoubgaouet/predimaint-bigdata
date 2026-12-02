-- Démonstration S17 : historique Azure PdM chargé dans Cassandra.
-- Lancer : docker compose exec cassandra cqlsh -k predimaint -f /schema/demo_s17.cql

-- 1. Q1 (requête principale) : les mesures de COMP-03 le 01/04/2015, la veille d'une panne.
--    Une seule partition lue : (machine_id, day). Les plus récentes d'abord (CLUSTERING ORDER BY ts DESC).
SELECT ts, vibration, pression, volt, rotate
  FROM readings_by_machine
 WHERE machine_id = 'COMP-03' AND day = '2015-04-01';

-- 2. Q1 sur une plage horaire : de 00:00 à 06:00 le jour de la panne (02/04/2015).
--    La clé de regroupement ts permet de filtrer une plage DANS la partition.
SELECT ts, vibration, pression, volt, rotate
  FROM readings_by_machine
 WHERE machine_id = 'COMP-03' AND day = '2015-04-02'
   AND ts >= '2015-04-02 00:00:00+0000' AND ts <= '2015-04-02 06:00:00+0000';

-- 3. Q4 : l'historique des pannes, interventions et erreurs de COMP-03 (une seule partition).
SELECT ts, event_type, detail
  FROM events_by_machine
 WHERE machine_id = 'COMP-03'
 LIMIT 15;

-- 4. Q4 sur une période : les événements de COMP-03 en avril 2015.
SELECT ts, event_type, detail
  FROM events_by_machine
 WHERE machine_id = 'COMP-03'
   AND ts >= '2015-04-01 00:00:00+0000' AND ts < '2015-05-01 00:00:00+0000';
