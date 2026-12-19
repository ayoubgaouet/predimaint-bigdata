# Lance le job Spark batch des indicateurs (MTBF, disponibilité, score de santé), puis envoie les
# résultats dans Odoo si la variable ODOO_KEY est définie.
# Prérequis : pile démarrée (scripts\demarrer.ps1), historique chargé dans Cassandra.
#
# Usage (PowerShell) :
#   & ".\scripts\lancer_batch.ps1"                    # une exécution
#   & ".\scripts\lancer_batch.ps1" -Intervalle 60     # exécution planifiée : toutes les 60 minutes (Ctrl+C pour arrêter)
#   & ".\scripts\lancer_batch.ps1" -MttrHeures 12     # autre hypothèse de durée de réparation
# En production, la même commande serait planifiée chaque nuit (Planificateur de tâches Windows ou cron).
param(
    [int]$Intervalle = 0,
    [double]$MttrHeures = 8
)
$ErrorActionPreference = "Stop"
$racine = Split-Path -Parent $PSScriptRoot
$compose = Join-Path $racine "docker-compose.yaml"
$python = Join-Path $racine "simulator\.venv\Scripts\python.exe"

docker compose -f "$compose" --profile spark up -d --pull never ed-pyspark-jupyter
if ($LASTEXITCODE -ne 0) { throw "Le conteneur Spark n'a pas démarré" }

while ($true) {
    Write-Host "`n=== Job batch lancé le $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss') ==="
    # Le connecteur Spark-Cassandra est gardé en cache dans spark\.ivy2 : pas besoin d'Internet après le 1er lancement.
    # Spark écrit ses journaux sur la sortie d'erreur : en mode « Stop », PowerShell les prendrait pour des erreurs.
    $ErrorActionPreference = "Continue"
    docker compose -f "$compose" exec -T ed-pyspark-jupyter spark-submit `
        --conf spark.jars.ivy=/home/jovyan/work/.ivy2 `
        --packages com.datastax.spark:spark-cassandra-connector_2.12:3.3.0 `
        /home/jovyan/work/batch_indicateurs.py --mttr-heures $MttrHeures 2>&1 |
        ForEach-Object { "$_" } |
        Where-Object { $_ -notmatch '^\d\d/\d\d/\d\d .* (INFO|WARN) |^\s*(found|downloading|::|\||-{5}|Ivy|Spark context|confs|resolving|retrieving|\d+ artifacts)|from central in|added as a dependency|jars for the packages|^\s*$' }
    $code = $LASTEXITCODE
    $ErrorActionPreference = "Stop"
    if ($code -ne 0) { throw "Échec du job batch (code $code)" }

    if ($env:ODOO_KEY) {
        & $python (Join-Path $racine "connecteur\envoyer_sante_odoo.py")
    } else {
        Write-Host "ODOO_KEY non définie : résultats non envoyés dans Odoo (connecteur\envoyer_sante_odoo.py)."
    }

    if ($Intervalle -le 0) { break }
    Write-Host "Prochaine exécution dans $Intervalle minute(s)..."
    Start-Sleep -Seconds ($Intervalle * 60)
}
