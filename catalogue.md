# Catalogue des données
Les chemins sont relatifs à /state/lake. Chaque table possède un journal Delta et un schéma consultable par Spark SQL avec DESCRIBE TABLE delta.`/chemin`. Les propriétaires ci-dessous désignent les rôles du trinôme.

| Table | Grain et clé | Source et mise à jour | Champs et usage | Responsable |
|---|---|---|---|---|
| bronze_orders | une commande, id | CSV Olist, reconstruction batch | dates brutes, région, source et horodatage d’ingestion | Ingestion |
| bronze_kafka | un message, partition + offset sur le topic orders | Kafka, chaque micro-lot | JSON brut et horodatage Kafka | Ingestion |
| quarantine | une commande historique invalide | avant Silver | chronologie ou champs obligatoires invalides | Qualité |
| silver_orders | une commande, id | batch puis fusion des jalons Kafka | dates typées, région et état reconstitué | Qualité |
| gold_orders | une commande, id | jointure du score au dernier état Silver | jours écoulés, jours restants, label et probabilité de retard | ML |
| gold_cube | une région et un mois d’achat | recalcul SQL à chaque publication | nombre de commandes, livraisons classables, retards et taux | Analytics |
| bench_bronze et bench_gold | événement synthétique puis groupe horaire | benchmark explicite | mesure de charge isolée | Ingestion |

Les dates Olist sont interprétées sur une horloge commune. Le retard compare les jours calendaires. Les dates non disponibles sont nulles. Une livraison inconnue est exclue du dénominateur du taux de retard.
Les identifiants techniques sont pseudonymes. La projection source élimine les identifiants clients, adresses, avis et coordonnées GPS. La présentation raccourcit les identifiants affichés. Les volumes appartiennent à l’environnement Docker local du trinôme. Les interfaces sont liées à localhost, Kafka reste sur le réseau interne. Les accès administrateur au poste et à Docker donnent accès aux données. Usage pédagogique sur poste personnel. Après évaluation, supprimer explicitement les volumes de ce projet et les copies locales des données si leur conservation n’est plus nécessaire.

