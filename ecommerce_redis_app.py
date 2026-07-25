import redis
import time
import json

class EcommerceRedisApp:
    def __init__(self, host='localhost', port=6379, password=None):
        self.r = redis.Redis(host=host, port=port, password=password, decode_responses=True)

    def init_sample_data(self):
        print("=== 1. Initialisation du catalogue produits et utilisteurs ===")
        # Utilisateurs
        self.r.hset("user:1001", mapping={"name": "Mamadou", "email": "mam@email.com", "created_at": "2026-07-15"})
        
        # Produits
        self.r.hset("product:2001", mapping={"name": "Laptop PC Gamer", "price": "999.99", "stock": "50"})
        self.r.hset("product:2002", mapping={"name": "Souris Sans Fil", "price": "29.99", "stock": "150"})
        print("Catalogue initialisé avec succès.")

    def manage_user_session(self, user_id, session_token):
        print(f"\n=== 2. Gestion de Session pour Utilisateur {user_id} ===")
        # SET session avec TTL de 3600 secondes
        self.r.set(f"session:{session_token}", user_id, ex=3600)
        retrieved_user = self.r.get(f"session:{session_token}")
        print(f"Session enregistrée [session:{session_token}] -> User ID: {retrieved_user}")

    def manage_cart(self, user_id, product_id, quantity):
        print(f"\n=== 3. Gestion du Panier d'Achat (User {user_id}) ===")
        cart_key = f"cart:{user_id}"
        self.r.hset(cart_key, product_id, quantity)
        cart_content = self.r.hgetall(cart_key)
        print(f"Contenu actuel du panier {cart_key} : {cart_content}")

    def execute_order_transaction(self, user_id, product_id, qty):
        print(f"\n=== 4. Validation de Commande & Stock (Transaction MULTI/EXEC/WATCH) ===")
        stock_key = f"product:{product_id}:stock"
        cart_key = f"cart:{user_id}"
        
        # S'assurer que la clé de stock existe
        if not self.r.exists(stock_key):
            self.r.set(stock_key, 50)

        pipe = self.r.pipeline()
        try:
            pipe.watch(stock_key)
            current_stock = int(pipe.get(stock_key))
            print(f"Stock disponible pour {product_id} : {current_stock}")

            if current_stock >= qty:
                pipe.multi()
                pipe.decrby(stock_key, qty)
                pipe.hdel(cart_key, product_id)
                res = pipe.execute()
                print(f"Transaction réussie ! Nouveau stock : {res[0]}")
                
                # Enregistrement dans Redis Stream
                stream_id = self.r.xadd("orders:stream", {
                    "user_id": user_id,
                    "product_id": product_id,
                    "quantity": qty,
                    "status": "COMPLETED"
                })
                print(f"Commande ajoutée au Stream orders:stream [ID: {stream_id}]")

                # Mise à jour du leaderboard (Sorted Set)
                self.r.zincrby("sales:ranking", qty, f"product:{product_id}")
                print(f"Classement des ventes mis à jour pour product:{product_id}")
            else:
                pipe.unwatch()
                print("Stock insuffisant !")
        except redis.WatchError:
            print("Erreur de concurrence (WatchError) : Le stock a été modifié par une autre transaction.")

    def get_top_products(self):
        print("\n=== 5. Dynamic Leaderboard (Top Produits) ===")
        top_products = self.r.zrevrange("sales:ranking", 0, 4, withscores=True)
        for rank, (prod, score) in enumerate(top_products, start=1):
            print(f"Rang {rank}: {prod} - Ventes: {int(score)}")

    def check_rate_limit(self, client_ip):
        print(f"\n=== 6. Rate Limiting pour IP {client_ip} ===")
        key = f"rate:{client_ip}:api"
        requests = self.r.incr(key)
        if requests == 1:
            self.r.expire(key, 60)
        print(f"Nombre de requêtes effectuées dans la fenêtre : {requests}/100")
        return requests <= 100

if __name__ == "__main__":
    print("Code source de démonstration Redis E-Commerce prêt.")
