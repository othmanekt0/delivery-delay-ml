# Validation sur le poste Docker

Deux exécutions du DAG livraisons_olist se sont terminées avec succès. Le détail par tâche figure dans airflow.json. La seconde exécution, validation_flux_concurrent, émet les jalons de 120 commandes pendant que le consommateur Kafka fonctionne. Le moteur Docker disposait d’environ 7,7 Gio. Le calcul Spark utilise deux threads locaux.

| Vérification | Résultat obtenu |
|---|---|
| Cinq tâches Airflow | historical, train, publish, replay et stream réussies sur les deux exécutions |
| Rapprochement indépendant | 27 régions identiques au recalcul depuis le CSV, 86 629 commandes, 82 289 livraisons classables et 5 844 retards |
| Modèle au seuil de 20 % | 60 450 commandes d’apprentissage, 18 605 de test, 111 vrais positifs, 130 faux positifs, 751 faux négatifs et 17 613 vrais négatifs |
| Dernier micro-lot du second rejeu | 11 événements métier, aucun rejet dans ce lot, environ 103 secondes entre le plus ancien message du lot et la fin de publication |
| Charge Spark | 980 000 événements uniques après déduplication de 1 000 000 de lignes, durée mesurée 24,878 s |
| Restitution | Le filtre RJ affiche les valeurs d’une seule région. La vérification dans le navigateur a porté sur les 27 lignes avant filtre et une ligne après filtre |
| Supervision | Prometheus a reçu les mesures, le dashboard Grafana provisionné contient quatre panneaux, le service MLflow a répondu au contrôle de santé |

Le délai de 103 secondes inclut l’attente et le recalcul complet des tables Gold sur ce poste. Cette mesure est celle du lot final. Elle ne constitue pas une garantie de faible latence. Les captures sont des vues du système en fonctionnement. L’identifiant MLflow de l’entraînement final figure dans evaluation.json.

Pour répéter le contrôle indépendant, exécuter `python verifier.py` depuis la racine du dépôt.

