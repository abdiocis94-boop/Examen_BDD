                         Projet Base de données NoSQL

Dans ce projet, , nous utilisons Redis (Remote Dictionary Server) qui est une base de données NoSQL open-source de type clé-valeur en mémoire, pouvant servir de base de données, cache, broker de messages et moteur de streaming. Contrairement aux bases de données disque, Redis conserve l'intégralité de ses données en mémoire RAM, ce qui lui confère des performances exceptionnelles pour les opérations de lecture et d'écriture. En use case nous utilisons une plateforme de E-commerce en temps réel
Partie 1 — Architecture 
-Architecture génerale: Redis suit une architecture client-serveur simple mais puissante Client Redis -- Serveur Redis -- Mémoire (RAM)  -Boucle d'événements mono-thread: son aspect le plus distinctif est sa nature mono thread 
*Les commandes sont traitées une par une, éliminant les problèmes de concurrence complexes
*Utilisation d'une boucle d'événements pour gérer efficacement multiples connexions client
*Haute performance grâce à des structures de données optimisées et des algorithmes efficaces
-En persistance, Redis utilise l'AOF pour la durabilité en fonctionnement normal et peut produire des snapshots RDB pour les sauvegardes.  
-Haute disponibilité et scalabilité
Redis propose plusieurs mécanismes pour la haute disponibilité :
Redis Sentinel : Surveillance, basculement automatique, notification
Redis Cluster : Sharding automatique, haute disponibilité intégrée
Redis Cluster utilise 16 384 hash slots pour répartir les données entre les nœuds. Chaque clé est mappée vers un slot, et les slots sont distribués entre les primaires. Le cluster utilise un modèle maître-réplica où chaque hash slot possède un maître et N réplicas.
# Configuration minimale d'un cluster : 3 nœuds (nombre impair)
Partie 2 — Modèle de données       
-Fonctionnement: Redis fonctionne comme un magasin clé-valeur où :
*Chaque donnée possède une clé unique (de type chaîne)
*Les valeurs peuvent être de différents types de données
*Les clés sont organisées dans un espace de noms plat (pas d'imbrication) 
Ces types de données supportés et commandes principales sont strings (SET, GET, INCR), lists (LPUSH, RPUSH, LRANGE), sets (SADD, SMEMBERS), Sorted Sets (ZADD, ZRANGE), Hashes (HSET, HGET, HGETALL), Bitmaps / HyperLogLogs (SETBIT, PFADD) et Streams (XADD, XREAD). 
Exemple de Stockage d'un profil utilisateur dans un Hash: 
> HSET user:1 name "John" age 25 country "SENEGAL"
(integer) 3
> HGETALL user:1
1) "name"
2) "John"
3) "age"
4) "25"
5) "country"
6) "SENEGAL"            
-Comparaison avec le modèle relationnel  
Modèle/ Redis: Clé-valeur, Modèle relationnel (MySQL): Tables structurées avec relations  
Schéma/ Redis: flexible, sans schéma prédéfini, Modèle relationnel: schéma rigide défini à l'avance
Performances/ Redis: très rapide, Modèle relationnel: plus lente avec les grosses données
Scalabilité/ Redis: Horizontale facile (Cluster),  Modèle relationnel: Nécessite plus de planification
Transactions/  Redis: ACID limité, Modèle relationnel: ACID complet 
Requêtes/  Redis: commande simple, pas de SQL, Modèle relationnel: SQL complexe
##Pour le use case nous utilisons une plateforme e-commerce, alors une modelisation adaptée est: 
# Utilisateurs (Hashes)
HSET user:1001 name "Mamadou" email "mam@email.com" created_at "2026-07-15"
# Sessions utilisateur (Strings avec TTL)
SET session:abc123 "1001" EX 3600
# Panier d'achat (Hashes)
HSET cart:1001 product:2001 "2" product:2002 "1"
# Catalogue produits (Hashes)
HSET product:2001 name "Laptop/PC" price "999.99" stock "50"
# Classement des ventes (Sorted Set)
ZADD sales:ranking 150 "product:2001" 89 "product:2002"
# Événements de commande (Streams)
XADD orders:stream * user_id "1001" product_id "2001" quantity "2"
# Cache de pages (Strings avec TTL)
SET page:homepage "<html>...</html>" EX 300

Partie 3 — Modèle de cohérence   
Niveaux de cohérence offerts, le support transactionnel
-Redis propose un mécanisme de transactions via les commandes MULTI et EXEC:
 > MULTI
OK
> SET user:1:name "Ali"
QUEUED
> INCR user:1:visits
QUEUED
> EXEC
1) OK
2) (integer) 42  
-Caractéristiques :
Niveau d'isolation sérialisable : les transactions sont véritablement sérialisables
Exécution atomique : toutes les commandes sont exécutées ou aucune
Pas de rollback : Redis ne supporte pas le rollback
Mono-thread : garantit qu'aucune autre commande ne s'exécute pendant la transaction
-Optimistic locking avec WATCH
Redis implémente le verrouillage optimiste via WATCH: 
> WATCH user:1:balance
OK
> GET user:1:balance
"100"
> MULTI
OK
> DECRBY user:1:balance 50
QUEUED
> EXEC
1) (integer) 50
Si la clé surveillée est modifiée avant EXEC, la transaction échoue
-Scripts Lua
Pour des opérations plus complexes nécessitant atomicité, Redis recommande l'utilisation de scripts Lua:
 -- Script de transfert de fonds atomique
local balance = redis.call('GET', KEYS[1])
if tonumber(balance) >= tonumber(ARGV[1]) then
    redis.call('DECRBY', KEYS[1], ARGV[1])
    redis.call('INCRBY', KEYS[2], ARGV[1])
    return 1
else
    return 0
end
Exécution :> EVAL "..." 2 user:1:balance user:2:balance 50
-Niveaux de cohérence
#Cohérence forte: Transactions MULTI/EXEC avec WATCH
#Cohérence éventuelle: Réplication asynchrone entre maître et réplicas
#Atomicité: Commandes individuelles atomiques (mono-thread)

Partie 4 — Use Case : Une plateforme E-commerce en Temps Réel
-Justification du choix technologique
Redis est particulièrement adapté pour une plateforme e-commerce en raison de :
Gestion des sessions : Stockage temporaire des sessions utilisateur avec TTL
Panier d'achat : Structures de données adaptées (Hashes)
Classements en temps réel : Sorted Sets pour les produits populaires
Gestion des stocks : Opérations atomiques pour éviter les surventes
File d'attente : Redis Streams pour le traitement des commandes
Cache : Mise en cache des pages produits pour réduire la latence
Analyse en temps réel : Métriques et statistiques instantanées
-Modélisation des données
1. Gestion des utilisateurs et des connexions
-Sessions (session:xxx) : Stockées sous forme de String (chaîne de caractères). Chaque session contient simplement l'identifiant de l'utilisateur connecté. Un TTL (durée de vie) de 3600 secondes (1 heure) est défini pour déconnecter automatiquement les utilisateurs inactifs et libérer de la mémoire.
-Utilisateurs (user:{id}) : Stockés sous forme de Hash (objet). C'est pratique pour accéder ou modifier rapidement un champ spécifique (ex : uniquement l'email) sans avoir à charger tout l'objet. On y trouve le nom, l'email et la date d'inscription.
2. Catalogue produits
-Produits (product:{id}) : Également en Hash pour les mêmes raisons. Chaque produit possède un nom, un prix, un stock disponible et une description. Ce format permet de mettre à jour le prix ou le stock en une seule commande.
3. Gestion du panier et des achats
-Paniers (cart:{user}) : Encore un Hash, mais cette fois les champs sont les identifiants des produits et leurs valeurs sont les quantités souhaitées. Cela permet d'ajouter/retirer un article ou de modifier sa quantité de manière ultra-rapide sans avoir à réécrire tout le panier.
-Commandes (orders:stream) : Utilisation d'un Stream (flux). C'est parfait pour enregistrer les événements d'achat dans l'ordre chronologique. Chaque nouvelle commande est ajoutée comme un événement contenant toutes les données (produits, montant, date). Cela permet de rejouer l'historique ou de traiter les commandes en temps réel.
4. Statistiques et classements
-Ventes (sales:rank) : Stockées dans un Sorted Set (ensemble trié). Les membres sont les produits et leur score est la quantité vendue. Grâce à cette structure, on obtient instantanément le classement des meilleures ventes (ex : top 20) sans faire de calculs lourds.
5. Optimisation des performances et sécurité
-Cache des pages (page:{url}) : En String, il contient le code HTML complet d'une page générée. Avec un TTL de 300 secondes (5 minutes), les pages statiques ou semi-dynamiques sont servies très rapidement sans solliciter la base de données principale, tout en se rafraîchissant régulièrement.
-Limitation de débit (rate:{ip}) : En String, cette clé compte le nombre de requêtes effectuées par une adresse IP. Avec un TTL de 60 secondes, on peut facilement bloquer ou ralentir un utilisateur qui dépasse un certain nombre de requêtes par minute, protégeant ainsi le serveur contre les attaques ou les abus.
Resumons que cette modélisation exploite intelligemment la diversité des structures Redis :
Les String pour les données simples et temporaires (sessions, cache, compteurs).
Les Hash pour les objets manipulables (utilisateurs, produits, paniers).
Les Sorted Set pour les classements en direct (ventes).
Les Stream pour les historiques et flux d'événements (commandes).
Les TTL sont placés stratégiquement sur les données éphémères (sessions, cache, taux) pour maîtriser la mémoire et garantir des données fraîches. Le reste (utilisateurs, produits, commandes) est conservé de manière persistante car ce sont les données "métier" essentielles.

### Requêtes critiques en langage natif Redis
-Gestion de session utilisateur
# Création de session au login
> SET session:abc123 "1001" EX 3600
OK
# Vérification de session
> GET session:abc123
"1001"
#créer un hash 
HSET user:1001 name "Alice" age "30" email "alice@test.com"
# Récupération des infos utilisateur
> HGETALL user:1001
1) "name"
2) "Alice"
3) "email"
4) "alice@test.com"
-Gestion du panier d'achat
# Ajout au panier
> HSET cart:1001 product:2001 "2"
(integer) 1
> HSET cart:1001 product:2002 "1"
(integer) 1
# Consultation du panier
> HGETALL cart:1001
1) "product:2001"
2) "2"
3) "product:2002"
4) "1"
# Suppression d'un article
> HDEL cart:1001 product:2002
(integer) 1
-Vérification de stock et validation de commande (Transaction atomique)
# Transaction avec vérification de stock
> WATCH product:2001:stock
OK
> GET product:2001:stock
"50"
> MULTI
OK
> DECRBY product:2001:stock 2
QUEUED
> HSET cart:1001 product:2001 "0"
QUEUED
> EXEC
1) (integer) 48
2) (integer) 1

-Enregistrement de commande (Stream)
# Ajout d'une commande dans le stream
> XADD orders:stream * user_id "1001" product_id "2001" quantity "2" total "1999.98"
"1742589123456-0"
# Lecture des commandes récentes
> XREVRANGE orders:stream + - COUNT 10
1) 1) "1742589123456-0"
   2) 1) "user_id"
      2) "1001"
      3) "product_id"
      4) "2001"
      5) "quantity"
      6) "2"
      7) "total"
      8) "1999.98"

-Classement des produits (Leaderboard)
# Mise à jour du classement des ventes
> ZINCRBY sales:ranking 2 "product:2001"
"152.0"
> ZINCRBY sales:ranking 1 "product:2002"
"90.0"
# Top 5 des produits les plus vendus
> ZREVRANGE sales:ranking 0 4 WITHSCORES
1) "product:2001"
2) "152"
3) "product:2002"
4) "90"
5) "product:2003"
6) "75"

-Cache de pages produits
# Mise en cache d'une page produit
> SET page:product:2001 "<html>...</html>" EX 300
OK
# Lecture du cache
> GET page:product:2001
"<html>...</html>"
# Invalidation du cache (mise à jour produit)
> DEL page:product:2001
(integer) 1

-Rate Limiting (API)
# Incrémentation du compteur d'appels API
> INCR rate:192.168.1.1:api
(integer) 1
> EXPIRE rate:192.168.1.1:api 60
(integer) 1

# Vérification du taux (si > 100 requêtes/min)
> GET rate:192.168.1.1:api
"45"

-Script Lua complexe : Finalisation de commande

-- finalize_order.lua (name script)
-- KEYS[1]: panier utilisateur
-- KEYS[2]: stock produit
-- KEYS[3]: stream commandes
-- ARGV[1]: user_id
-- ARGV[2]: total

local cart = redis.call('HGETALL', KEYS[1])
local items = {}
local total = 0

for i = 1, #cart, 2 do
    local product = cart[i]
    local quantity = tonumber(cart[i+1])
    if quantity > 0 then
        local stock = redis.call('GET', 'stock:' .. product)
        if not stock or tonumber(stock) < quantity then
            return {err = "Stock insuffisant pour " .. product}
        end
        redis.call('DECRBY', 'stock:' .. product, quantity)
        redis.call('ZINCRBY', 'sales:ranking', quantity, product)
        table.insert(items, product .. ':' .. quantity)
    end
end

redis.call('DEL', KEYS[1])
redis.call('XADD', KEYS[3], '*', 'user_id', ARGV[1], 'items', table.concat(items, ','), 'total', ARGV[2])

return {ok = "Commande finalisée"}

Pour l'éxécution :
> EVAL "$(cat finalize_order.lua)" 3 cart:1001 stock:2001 orders:stream "1001" "1999.98"

Conclusion: Redis est une solution NoSQL puissante pour les applications nécessitant des performances extrêmes et une faible latence. Son architecture mono-thread, ses structures de données avancées et ses mécanismes de persistance en font un choix idéal pour des cas d'usage comme le e-commerce en temps réel, la gestion de sessions, les classements dynamiques et le caching. La comparaison avec le modèle relationnel montre que Redis excelle là où la flexibilité, la vitesse et la scalabilité horizontale sont prioritaires, tandis que les bases relationnelles restent adaptées aux données fortement structurées nécessitant des transactions complexes.


**** installation et utilisation, a enlever après avant soumission 
Commandes d'installation et configuration
Installation sur Ubuntu/Debian
bash
# Mise à jour des paquets
sudo apt update

# Installation de Redis
sudo apt install redis-server -y

# Vérification du service
sudo systemctl status redis-server
Fichier de configuration (/etc/redis/redis.conf)
bash
# Activer la persistance AOF
appendonly yes
appendfilename "appendonly.aof"
appendfsync everysec

# Configuration RDB
save 900 1
save 300 10
save 60 10000

# Persistance hybride (Redis >= 4.0)
aof-use-rdb-preamble yes

# Mémoire maximale
maxmemory 2gb
maxmemory-policy allkeys-lru

# Activer le cluster (pour production)
cluster-enabled yes
cluster-config-file nodes.conf
cluster-node-timeout 5000
Démarrer Redis avec configuration personnalisée
bash
# Démarrer avec un fichier de config spécifique
redis-server /etc/redis/redis.conf

# Démarrer en arrière-plan
redis-server --daemonize yes
Interface CLI
bash
# Connexion locale
redis-cli

# Connexion avec authentification
redis-cli -u redis://username:password@localhost:6379

# Connexion via Docker
docker exec -it <container-id> redis-cli
Commandes de monitoring
bash
# Statistiques en temps réel
redis-cli INFO

# Surveillance des commandes
redis-cli MONITOR

# Voir les clés
redis-cli KEYS "*"
redis-cli SCAN 0

# Vérifier le type d'une clé
redis-cli TYPE user:1001

NB : Ces commandes sont exactement ce qu'il vous faut pour une installation locale, à condition de désactiver la ligne cluster-enabled yes (ou de la laisser en no). Une fois cette modification faite, vous pourrez utiliser redis-cli et toutes vos commandes SET/HSET/HGETALL directement sur votre propre machine !

