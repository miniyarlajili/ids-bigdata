# La démo en images — quoi montrer, dans quel ordre, quoi dire

**L'idée du projet en 3 lignes**

- On a des **connexions réseau** enregistrées (16 millions).
- On les **rejoue** comme si elles arrivaient maintenant, 1 000 par seconde.
- Un programme les **surveille** et **sonne l'alarme** quand il voit une attaque.

**Le trajet d'une connexion**

```
Données  →  Producteur  →  Kafka  →  Spark  →  Bases NoSQL  →  Kibana
(2018)      (envoie)       (file     (compte    (garde les      (écran)
                           d'attente) et alerte)  alertes)
```

**Pour lancer la démo : 2 commandes**

```powershell
powershell -ExecutionPolicy Bypass -File scripts\demarrer_demo.ps1
powershell -ExecutionPolicy Bypass -File scripts\demo.ps1
```
La 1re prépare tout (attendre « TOUT EST PRET »). La 2e fait la démo : elle ouvre les écrans ci-dessous
dans cet ordre, et tu appuies sur **Entrée** pour avancer.

## 1. Les services (Docker)

```
NAME            STATUS
cassandra       Up (healthy)
elasticsearch   Up
kafka           Up
kafka-ui        Up
kibana          Up
redis           Up
spark-master    Up
spark-worker    Up
```

**C'est quoi ?** Les 8 logiciels du projet, lancés ensemble par Docker.

**Je dis :**
> « Mon projet utilise 8 services. Un seul fichier, docker-compose.yml, les lance tous. »

## 2. Le nettoyage des données (batch)

![Répartition des étiquettes](captures/batch_repartition.png)

**C'est quoi ?** Avant le temps réel, Spark a nettoyé toutes les données une fois (16 minutes).

**Je dis :**
> « J'avais 16,2 millions de lignes brutes. Spark a enlevé les doublons et les lignes invalides :
> il reste 15,7 millions de connexions. Le fichier est passé de 6,9 Go à 2 Go.
> 85 % du trafic est normal, 15 % sont des attaques. »

## 3. Spark est prêt

![Spark Master](captures/spark_master.png)

**C'est quoi ?** La page de contrôle de Spark (localhost:8080).

**Où regarder ?** `Alive Workers: 1` et la ligne `IDS-streaming-detect ... RUNNING`.

**Je dis :**
> « Mon programme de détection tourne sur Spark. Il attend le trafic. »

## 4. Les connexions arrivent dans Kafka

![Kafka UI](captures/kafka_liste.png)

![Une connexion](captures/kafka_message.png)

**C'est quoi ?** La file d'attente (localhost:8090). **Une ligne = une connexion réseau.**
En cliquant sur **+**, on voit son contenu : port visé (`dst_port`), durée, nombre de paquets.

**Je dis :**
> « Le producteur envoie 1 000 connexions par seconde dans Kafka. Kafka les garde :
> si Spark tombe en panne, rien n'est perdu. »

## 5. Spark détecte

![Console Spark](captures/console_spark.png)

**C'est quoi ?** Le journal de Spark. Toutes les 2 secondes, il prend les nouvelles connexions dans Kafka,
il compte, et il compare aux seuils.

**Où regarder ?**

- `900 flux/s, latence 1.0 s` → il reçoit environ 1 000 connexions par seconde et répond en 1 seconde.
- `0 alerte(s)` → trafic normal.
- `1 alerte(s)` → **attaque détectée**.

**Je dis :**
> « Spark compte les connexions par tranches de 10 secondes. Exemple : plus de 100 connexions très courtes
> vers le port SSH, c'est une attaque par force brute. Ici on voit les alertes apparaître. »

## 6. Le tableau de bord Kibana — le moment fort

![Kibana](captures/kibana.png)

**C'est quoi ?** L'écran de surveillance (localhost:5601). Il se met à jour tout seul toutes les 5 secondes.

**Où regarder ?**

- En haut : nombre de connexions analysées, nombre d'**alertes**, temps de réponse (2,4 s).
- La courbe **verte** : le trafic. La courbe **bleue** : les vraies attaques (le corrigé).
- En bas à droite : la liste des alertes — type (`DDoS/DoS`), gravité (`critical`), port (`80`).

**Je dis :**
> « Quand l'attaque commence, la courbe bleue monte et mes alertes apparaissent en 2 à 3 secondes.
> Ici : une attaque DDoS sur le port 80. Le système a compté jusqu'à 9 997 connexions en 10 secondes,
> le seuil est 5 000. »

## 7. Les alertes sont gardées dans les bases NoSQL

```
--- CASSANDRA
 alert_time          | dst_port | severity | metric_value | threshold
---------------------+----------+----------+--------------+-----------
 2026-12-11 21:31:05 |       22 |     high |         3257 |       100
 2026-12-11 21:31:00 |       22 |     high |         5592 |       100

--- REDIS
BruteForce   219
DDoS/DoS      72
PortScan       3
```

**C'est quoi ?** Les mêmes alertes, rangées dans 3 bases.

**Je dis :**
> « Cassandra garde l'historique des alertes. Redis garde les compteurs du moment, en mémoire.
> Elasticsearch sert à Kibana. Trois bases NoSQL, chacune son rôle. »

## 8. Les résultats et la conclusion

| Ce qu'on a mesuré | Résultat |
|---|---|
| Trafic rejoué pour l'évaluation | 8 journées, **7,5 millions** de connexions |
| Attaques par force brute (SSH, FTP) | détectées à **100 %** |
| Attaques DDoS / DoS | détectées **pendant les pics** (13 % à 100 % selon l'attaque) |
| Alertes | 262 émises, **253 justes**, 9 fausses |
| Temps pour donner l'alerte | environ **3 secondes** |
| Débit tenu sans perte | **5 000** connexions par seconde |
| Après une panne de Spark | **0** connexion perdue |
| Attaques lentes ou discrètes (Slowloris, web, infiltration) | **non détectées** — c'est la limite |

**Je dis :**
> « Le système détecte très bien les attaques massives, en 3 secondes, avec très peu de fausses
> alertes : 9 sur 262. Sa limite : les attaques lentes et discrètes passent sous les seuils.
> La suite serait d'ajouter du machine learning. »
