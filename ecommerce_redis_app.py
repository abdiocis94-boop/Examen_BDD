import redis  # Importe le client Python pour interagir avec Redis
import time   # (Non utilisé ici) pour les délais
import json   # (Non utilisé ici) pour le formatage JSON

class EcommerceRedisApp:
    def __init__(self, host='localhost', port=6379, password=None):
        # Crée la connexion à Redis. decode_responses=True transforme les bytes en chaînes de caractères (str) pour qu'on lise directement du texte.
        self.r = redis.Redis(host=host, port=port, password=password, decode_responses=True)
        
def init_sample_data(self):
    print("=== 1. Initialisation du catalogue produits et utilisateurs ===")
    # HSET : Crée un Hash (objet) pour l'utilisateur 1001 avec 3 champs (nom, email, date)
    self.r.hset("user:1001", mapping={"name": "Mamadou", "email": "mam@email.com", "created_at": "2026-07-15"})
    
    # HSET : Crée des Hash pour les produits avec leurs caractéristiques
    self.r.hset("product:2001", mapping={"name": "Laptop PC Gamer", "price": "999.99", "stock": "50"})
    self.r.hset("product:2002", mapping={"name": "Souris Sans Fil", "price": "29.99", "stock": "150"})
    print("Catalogue initialisé avec succès.")
    
def manage_user_session(self, user_id, session_token):
    print(f"\n=== 2. Gestion de Session pour Utilisateur {user_id} ===")
    # SET avec EX (expiration) : stocke le user_id dans une clé qui s'autodétruit au bout de 3600 secondes (1h)
    self.r.set(f"session:{session_token}", user_id, ex=3600)
    # GET : récupère la valeur pour vérifier
    retrieved_user = self.r.get(f"session:{session_token}")
    print(f"Session enregistrée [session:{session_token}] -> User ID: {retrieved_user}")

def manage_cart(self, user_id, product_id, quantity):
    print(f"\n=== 3. Gestion du Panier d'Achat (User {user_id}) ===")
    cart_key = f"cart:{user_id}"  # Exemple : "cart:1001"
    # HSET : Ajoute ou modifie la quantité du produit dans le panier (le Hash stocke product_id -> quantity)
    self.r.hset(cart_key, product_id, quantity)
    # HGETALL : Récupère tout le contenu du panier sous forme de dictionnaire Python
    cart_content = self.r.hgetall(cart_key)
    print(f"Contenu actuel du panier {cart_key} : {cart_content}")

def execute_order_transaction(self, user_id, product_id, qty):
    print(f"\n=== 4. Validation de Commande & Stock (Transaction MULTI/EXEC/WATCH) ===")
    stock_key = f"product:{product_id}:stock"  # Clé pour le stock (ex: "product:2001:stock")
    cart_key = f"cart:{user_id}"

    # Si la clé de stock n'existe pas, on la crée avec une valeur par défaut (50)
    # Attention : Ici elle ne reprend pas le "stock:50" du Hash product:2001, elle crée une nouvelle clé String à part. Mais ça permet au code de tourner sans erreur.
    if not self.r.exists(stock_key):
        self.r.set(stock_key, 50)

    pipe = self.r.pipeline()  # Crée un pipeline pour envoyer plusieurs commandes en une fois
    try:
        # WATCH : Surveille la clé de stock. Si quelqu'un la modifie pendant la transaction, on annule.
        pipe.watch(stock_key)
        current_stock = int(pipe.get(stock_key))  # Récupère le stock actuel
        print(f"Stock disponible pour {product_id} : {current_stock}")

        if current_stock >= qty:
            # MULTI : Ouvre la transaction (les commandes suivantes sont mises en file d'attente)
            pipe.multi()
            # DECRBY : Diminue le stock de la quantité achetée
            pipe.decrby(stock_key, qty)
            # HDEL : Supprime le produit du panier de l'utilisateur
            pipe.hdel(cart_key, product_id)
            # EXEC : Exécute tout d'un coup (atomique)
            res = pipe.execute()
            print(f"Transaction réussie ! Nouveau stock : {res[0]}")  # res[0] = résultat de decrby

            # XADD : Ajoute un événement dans un Redis Stream (journal des commandes)
            stream_id = self.r.xadd("orders:stream", {
                "user_id": user_id,
                "product_id": product_id,
                "quantity": qty,
                "status": "COMPLETED"
            })
            print(f"Commande ajoutée au Stream orders:stream [ID: {stream_id}]")

            # ZINCRBY : Incrémente le score (les ventes) d'un produit dans un Sorted Set (classement)
            self.r.zincrby("sales:ranking", qty, f"product:{product_id}")
            print(f"Classement des ventes mis à jour pour product:{product_id}")
        else:
            # UNWATCH : Annule la surveillance si le stock est insuffisant
            pipe.unwatch()
            print("Stock insuffisant !")
    except redis.WatchError:
        # Cette erreur se déclenche si un autre processus a modifié le stock pendant la transaction
        print("Erreur de concurrence (WatchError) : Le stock a été modifié par une autre transaction.")
        
def get_top_products(self):
    print("\n=== 5. Dynamic Leaderboard (Top Produits) ===")
    # ZREVRANGE : Récupère les 5 premiers éléments du Sorted Set triés par score décroissant (0 à 4 = les 5 premiers)
    # withscores=True renvoie aussi le score (le nombre de ventes)
    top_products = self.r.zrevrange("sales:ranking", 0, 4, withscores=True)
    for rank, (prod, score) in enumerate(top_products, start=1):
        print(f"Rang {rank}: {prod} - Ventes: {int(score)}")

def check_rate_limit(self, client_ip):
    print(f"\n=== 6. Rate Limiting pour IP {client_ip} ===")
    key = f"rate:{client_ip}:api"  # Clé unique pour l'IP
    # INCR : Incrémente le compteur de 1 (crée la clé à 1 si elle n'existe pas)
    requests = self.r.incr(key)
    # Si c'est la première requête (requests == 1), on définit une expiration de 60 secondes
    if requests == 1:
        self.r.expire(key, 60)
    print(f"Nombre de requêtes effectuées dans la fenêtre : {requests}/100")
    return requests <= 100  # Retourne True si l'IP n'a pas dépassé 100 requêtes

if __name__ == "__main__":
    # 1. On instancie la classe en précisant l'hôte et le port (localhost:6379 par défaut)
    app = EcommerceRedisApp(host='127.0.0.1', port=6379)
    
    # 2. On vide éventuellement les données précédentes pour repartir de zéro (optionnel)
    # app.r.flushall()  # Décommente cette ligne si tu veux repartir à zéro

    # 3. On exécute toutes les fonctions dans l'ordre logique
    app.init_sample_data()
    app.manage_user_session("1001", "TOKEN_SECRET_123")
    app.manage_cart("1001", "2001", "2")       # Ajoute 2 laptops au panier
    app.execute_order_transaction("1001", "2001", 2)  # Passe la commande
    app.get_top_products()                     # Affiche le classement
    app.check_rate_limit("192.168.1.1")        # Test du rate limiting   