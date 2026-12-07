# Présenter le projet en dix minutes

## Ouverture · 1 minute

« Une commande vient de quitter le vendeur. Le transporteur dispose-t-il encore d’assez de temps pour respecter la date annoncée ? Notre plateforme calcule un risque de retard au moment de la remise et construit une liste de commandes à examiner. »

Montrer le dashboard métier. Choisir la région RJ et lire un score individuel puis un taux régional. Le score concerne une seule commande ouverte. Le taux régional résume les livraisons déjà observées.

## Données et architecture · 2 minutes

Montrer une ligne du fichier orders.csv. Expliquer les quatre dates en suivant la commande dans son ordre naturel. La date effective sert uniquement à évaluer le résultat. Une livraison le jour annoncé est considérée ponctuelle.

Montrer le schéma Lambda. Le fichier historique initialise le suivi. Les nouveaux jalons passent par Kafka Connect et rejoignent la même commande en Silver. Un événement rejoué conserve son identifiant métier. Le cube Gold réunit les deux sources.

## Démonstration · 3 minutes

Lancer le DAG suffisamment tôt pour que Spark initialise ses tables pendant l’introduction. Dans Airflow, sélectionner livraisons_olist puis ouvrir la vue des tâches. Montrer historical et train terminées. Pendant le rejeu, ouvrir le tableau Grafana « Santé du flux de livraison » et commenter la taille du dernier lot. Ouvrir le dashboard métier en parallèle.

L’affichage peut évoluer par paliers. Spark publie à la fin d’un micro-lot et recalcule le cube entier. Le délai mesuré inclut l’attente Kafka et la publication Gold. Une fois le marqueur de fin reçu, le DAG passe au vert.

## Résultats et limites · 3 minutes

« Le modèle a été testé sur 18 605 commandes d’une période ultérieure à l’entraînement. Il a émis 241 alertes. Parmi elles, 111 correspondaient à un retard. Cela donne une précision de 46,1 %. Il y avait réellement 862 retards et seulement 111 ont été signalés. Le rappel est donc de 12,9 %. »

Expliquer que la file prioritaire peut servir à une équipe disposant de peu de temps, mais que le seuil actuel laisse de nombreux retards sans alerte. Le seuil devrait être choisi avec l’équipe selon sa capacité de traitement et vérifié sur une période ultérieure.

## Questions fréquentes · 1 minute

**Les données sont-elles réelles ?** Les 99 441 commandes Olist le sont. Les événements de la démonstration reprennent leurs vrais jalons dans l’ordre historique. Les événements du benchmark sont générés séparément.

**Pourquoi Spark ?** Le projet traite des fichiers et des flux dans un lakehouse commun. Un essai local à un million d’événements mesure le coût de la déduplication et de l’agrégation. Il ne suffit pas pour affirmer qu’un cluster multiserveur est économiquement nécessaire à ce volume.

**Pourquoi le second volume a-t-il un débit supérieur ?** La JVM et le moteur Delta ont déjà servi au premier essai. Il s’agit de deux mesures sur un poste. Pour mesurer la scalabilité, il faudrait répéter les essais dans des conditions comparables et fournir des intervalles de variation.

**Comment vérifier le résultat métier ?** Le script verifier.py recalcule les agrégats par région depuis le CSV et compare les résultats à l’export final du dashboard. Les cinq tâches Airflow et le run MLflow fournissent d’autres preuves d’exécution.

