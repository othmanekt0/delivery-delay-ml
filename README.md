# Prédiction des retards de livraison e-commerce

À la remise d’une commande au transporteur, un modèle Spark MLlib calcule son risque d’arriver après le jour annoncé. Ouvrir le tableau de suivi pour examiner les alertes ou explorer le taux de retard par région. Ce dossier constitue le dépôt local. Le rapport, la soutenance, le catalogue et les résultats accompagnent le code.

## Documents pour la soutenance

- [Guide de lancement depuis le Bureau et de démonstration devant le jury (PDF)](<documents/Guide de lancement et de démonstration.pdf>)
- [Guide de compréhension du projet pour le trinôme (PDF, 25 pages)](<documents/Comprendre le projet de livraison - Guide du trinôme.pdf>)
- [Fiche de proposition (PDF)](<documents/Fiche de proposition.pdf>)
- [Rapport technique (PDF)](<documents/Rapport technique.pdf>)
- [Support de soutenance (PDF)](<documents/Soutenance.pdf>)
- [Guide oral](<documents/Guide de soutenance.md>) et [fiches de contribution individuelle (PDF)](<documents/Fiches de contribution.pdf>)

## Démarrage sur Windows

Ouvrir PowerShell dans le dossier qui contient compose.yaml. Docker Desktop doit exécuter les conteneurs Linux. La première construction télécharge les images et dépendances et peut prendre plusieurs minutes. La configuration utilise deux threads Spark sur une machine locale. Le jeu de données préparé est inclus.

```powershell
docker compose up --build -d
docker compose ps
docker compose exec airflow airflow dags list
docker compose exec airflow airflow dags trigger livraisons_olist
docker compose logs -f worker
```

Attendre que le DAG apparaisse dans la liste avant le déclenchement. Le premier démarrage d’Airflow initialise sa base SQLite. Ctrl+C quitte la lecture des journaux. Un seul DAG s’exécute à la fois. Chaque exécution reconstruit l’état historique à la date de coupure puis applique le scénario de rejeu. Conserver le même nom de projet Compose pour retrouver les volumes.

| Interface | Adresse locale | Utilisation |
|---|---|---|
| Dashboard métier | http://localhost:18090 | Alertes, filtre par région et effectifs livrés |
| Airflow | http://localhost:18081 | DAG livraisons_olist et état de chaque tâche |
| MLflow | http://localhost:15000 | Expérience Retards Olist, paramètres, matrice et modèle |
| Grafana | http://localhost:13000/d/olist-flux | Délai Kafka vers Gold, rejets et fraîcheur |

Airflow standalone crée le compte admin. Son mot de passe local se consulte avec `docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt`. Grafana initialise son compte local admin avec le mot de passe admin et propose de le changer à la connexion. Garder ces interfaces sur le poste de démonstration.

## Démonstration

1. Ouvrir le dashboard, le DAG et Grafana. Déclencher livraisons_olist. La tâche historical écrit Bronze, vérifie les régions et les clés avec Great Expectations, puis construit Silver.
2. La tâche train entraîne la régression sur des commandes Olist et teste le modèle sur une période ultérieure. Ouvrir l’expérience MLflow et commenter les erreurs au seuil de 20 %.
3. publish crée les tables Gold. replay prépare trois jalons pour chacune des 120 commandes de démonstration. À la tâche stream, le producteur émet les jalons pendant que le consommateur tourne. Kafka Connect les publie dans le topic orders.
4. stream consomme les jalons par lots, fusionne les commandes dans Delta et republie le dashboard. Le compteur de commandes augmente lors de l’insertion. Une livraison reçue ferme le dossier. Les lots suivants peuvent aussi mettre à jour une commande déjà présente.
5. Vérifier les états Airflow et la fraîcheur Grafana. Sur le dashboard, les alertes affichées sont les 30 premières au niveau global. Le filtre régional s’applique à cette sélection.

```powershell
docker compose exec airflow airflow dags list-runs -d livraisons_olist
docker compose exec worker cat /state/evaluation.json
docker compose exec worker cat /state/monitor.json
docker compose exec kafka kafka-get-offsets --bootstrap-server kafka:9092 --topic orders
```

## Test de charge

Après le DAG, exécuter le benchmark. Il utilise ses propres tables Delta et ne modifie pas les commandes Olist. Il traite 100 000 puis 1 000 000 d’événements, dont un doublon toutes les 50 lignes. Le débit est celui du traitement Spark sur stockage local. Le délai Kafka vers Gold se mesure indépendamment pendant le rejeu réel.

```powershell
docker compose exec worker python benchmark.py
docker compose exec worker cat /state/benchmark.json
```

## Données et reproductibilité

Les fichiers d’entrée et leur licence figurent dans data/. Pour régénérer la projection, télécharger l’archive Olist depuis Kaggle puis exécuter `python prepare.py chemin/vers/archive.zip`. Le CSV produit contient 99 441 commandes et six colonnes. Les résultats du test de charge sont synthétiques. La période de rejeu commence le 1er juillet 2018. Le score utilise uniquement les informations connues à la remise au transporteur.

## Architecture et écarts par rapport à la proposition

La réalisation utilise **Kafka Connect FileStreamSource** pour l’ingestion et un **dashboard web léger** pour la restitution métier, deux options compatibles avec le cahier des charges. Ces choix remplacent NiFi et Superset prévus dans la fiche et réduisent les besoins de la démo locale. Les schémas, la traçabilité et les droits sont décrits dans catalogue.md. Le dossier resultats contient les preuves issues des exécutions.

## Arrêt

```powershell
docker compose stop
```

Les volumes persistent et permettent de revoir le dernier résultat au redémarrage. Les suppressions de volumes effacent l’historique du projet. Pour la soutenance, compléter contributions.md avec les noms, les réalisations et les preuves propres à chaque membre.

## Dossier de soutenance et vérifications

Ouvrir documents/Rapport technique.pdf (15 pages), documents/Soutenance.pdf (12 diapositives) et documents/Guide de soutenance.md. Les trois fiches individuelles imprimables sont dans documents/Fiches de contribution.pdf. Chaque étudiant doit y inscrire ses propres contributions.

Pour démarrer depuis le dossier du projet avec PowerShell, exécuter `.\Demonstration.ps1`. Ce script vérifie que le planificateur et le dashboard répondent, puis déclenche une exécution nommée. Pour comparer les totaux du cube livré au CSV sans démarrer Docker, exécuter `python verifier.py` (Python 3). Après une nouvelle exécution du même scénario, rafraîchir la copie avec `docker compose cp worker:/state/dashboard.json resultats/dashboard.json` avant la comparaison.

Le dossier resultats inclut le modèle enregistré par Spark MLlib, la matrice de confusion, le benchmark, les états des tâches Airflow, un extrait du dernier micro-lot et des captures des deux tableaux de bord.
