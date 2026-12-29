# Commandes asynchrones avec Spring Boot et Kafka

L'API publie chaque commande avec son identifiant comme clé. Deux consommateurs se partagent le traitement du stock. Un autre groupe reçoit chaque commande pour simuler l'envoi d'un email.

[Énoncé du chapitre 3 · Kafka](https://github.com/jeouit/Framework-JEE-et-Architecture-MisroServices/blob/c09bea61831ee9cb3919403446f0114021f8f7a8/Chapitre%203-%20TP%203_KAFKA_Spring_Boot_VF.docx) · Spring Boot 4.1.2 · JDK 21 · Docker Compose

```mermaid
flowchart LR
    A["POST /commandes"] --> B["Producteur JSON"]
    B --> T[["commandes · 3 partitions"]]
    T --> G["stock-group"]
    G --> S1["stock-1"]
    G --> S2["stock-2"]
    T --> M["mail-group"]
    M --> E["mail"]
```

## Exécution locale

Démarrer Docker Desktop et régler `JAVA_HOME` sur un JDK 21. Depuis la racine du dépôt, exécuter les commandes PowerShell suivantes. Sous Linux et macOS, utiliser `./mvnw` à la place de `.\mvnw.cmd`.

```powershell
docker compose up -d --wait
.\mvnw.cmd test
.\mvnw.cmd spring-boot:run
```

[Compose](compose.yaml) démarre ZooKeeper et Kafka avec les images Confluent 7.5.0 du cours. L'application accède au broker sur `localhost:9092`. Spring déclare le topic `commandes` avec trois partitions et un réplica. Si l'atelier JMS tourne déjà sur 8081, l'arrêter avant de lancer cette API.

## Envoyer et suivre une commande

Utiliser [requetes.http](requetes.http) dans IntelliJ ou ouvrir un second terminal PowerShell.

```powershell
$url = 'http://localhost:8081/commandes'
Invoke-RestMethod -Method Post -Uri $url -ContentType 'application/json' -Body '{"id":"1","produit":"PC Portable","quantite":10}'
```

La réponse HTTP 202 contient l'identifiant, la partition et l'offset confirmés par Kafka. Elle ne dépend pas de la fin du traitement du stock ou du mail. Une quantité nulle ou un identifiant vide entraîne une réponse HTTP 400.

Pour observer les deux consommateurs, publier une série de clés puis renvoyer la première.

```powershell
foreach ($id in (1..12) + @(1)) {
    $body = @{ id = "$id"; produit = 'Clavier'; quantite = 2 } | ConvertTo-Json
    Invoke-RestMethod -Method Post -Uri $url -ContentType 'application/json' -Body $body
}
```

Rechercher le même couple **partition et offset** dans les journaux. Chaque enregistrement doit apparaître chez un des deux consommateurs de stock et chez le consommateur mail en fonctionnement normal. Deux identifiants différents peuvent aboutir à la même partition. Pour une clé donnée, tant que le partitionnement reste inchangé, seule la valeur de l'offset progresse.

## Inspecter les groupes et les offsets

```powershell
docker compose exec kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic commandes
docker compose exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group stock-group
docker compose exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group mail-group
```

Pour le stock, un consommateur détient deux partitions et l'autre une. Le consommateur mail détient les trois dans son propre groupe. La colonne `LAG` indique le nombre d'enregistrements restant à lire. Après traitement, elle revient à zéro. Arrêter et relancer uniquement Spring permet de vérifier la reprise aux offsets validés. Le réglage `earliest` s'applique lorsqu'un groupe ne dispose pas d'un offset valide.

## Tests

Laisser les conteneurs actifs et arrêter toute autre instance de l'application pour réserver les deux groupes au test.

```powershell
.\mvnw.cmd test "-Dtest=GroupesIT"
docker compose down
```

[GroupesIT](src/test/java/ma/ateliers/kafka/GroupesIT.java) appelle l'API jusqu'à couvrir les trois partitions, répète une clé et compare les accusés de réception aux journaux des deux groupes. Les [tests unitaires](src/test/java/ma/ateliers/kafka/CommandeTest.java) vérifient la validation des commandes sans broker.

## Réalisation

Implémentation réalisée avec l'assistance de Codex à partir du support de cours. Le modèle utilise un record Java. Le désérialiseur JSON attend exclusivement le type `Commande`. Les traitements stock et mail sont simulés dans les journaux.
