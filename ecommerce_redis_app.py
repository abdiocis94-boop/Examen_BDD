"""
Projet NoSQL - Redis | Use case : plateforme E-commerce en temps reel
Master IA 2025/2026 - Dakar Institute of Technology

Prerequis :
    pip install redis
    redis-server doit tourner sur 127.0.0.1:6379

"""

import redis


class EcommerceRedisApp:

    def __init__(self, host='localhost', port=6379, password=None):
        # decode_responses=True : Redis renvoie du texte et non des bytes
        self.r = redis.Redis(host=host, port=port, password=password,
                             decode_responses=True)

    # ------------------------------------------------------------------
    # 1. Catalogue et utilisateurs -> HASH
    # ------------------------------------------------------------------
    def init_sample_data(self):
        print("=== 1. Initialisation du catalogue produits et utilisateurs ===")
        self.r.hset("user:1001", mapping={
            "name": "Mamadou",
            "email": "mam@email.com",
            "created_at": "2026-07-15"
        })
        self.r.hset("product:2001", mapping={
            "name": "Laptop PC Gamer", "price": "999.99", "stock": "50"
        })
        self.r.hset("product:2002", mapping={
            "name": "Souris Sans Fil", "price": "29.99", "stock": "150"
        })
        print("  user:1001   ->", self.r.hgetall("user:1001"))
        print("  product:2001->", self.r.hgetall("product:2001"))
        print("  product:2002->", self.r.hgetall("product:2002"))

    # ------------------------------------------------------------------
    # 2. Session -> STRING + TTL
    # ------------------------------------------------------------------
    def manage_user_session(self, user_id, session_token):
        print(f"\n=== 2. Gestion de session (utilisateur {user_id}) ===")
        self.r.set(f"session:{session_token}", user_id, ex=3600)
        print(f"  session:{session_token} -> {self.r.get(f'session:{session_token}')}")
        print(f"  TTL restant : {self.r.ttl(f'session:{session_token}')} s")

    # ------------------------------------------------------------------
    # 3. Panier -> HASH (champ = produit, valeur = quantite)
    # ------------------------------------------------------------------
    def manage_cart(self, user_id, product_id, quantity):
        print(f"\n=== 3. Panier d'achat (utilisateur {user_id}) ===")
        cart_key = f"cart:{user_id}"
        self.r.hset(cart_key, product_id, quantity)
        print(f"  {cart_key} -> {self.r.hgetall(cart_key)}")

    # ------------------------------------------------------------------
    # 4. Commande -> WATCH / MULTI / EXEC (transaction optimiste)
    # ------------------------------------------------------------------
    def execute_order_transaction(self, user_id, product_id, qty):
        print("\n=== 4. Validation de commande (WATCH / MULTI / EXEC) ===")
        product_key = f"product:{product_id}"   # le stock vit DANS le hash produit
        cart_key = f"cart:{user_id}"

        pipe = self.r.pipeline()
        try:
            pipe.watch(product_key)                       # verrou optimiste
            current_stock = int(pipe.hget(product_key, "stock"))
            print(f"  Stock avant commande : {current_stock}")

            if current_stock >= qty:
                pipe.multi()                              # ouverture transaction
                pipe.hincrby(product_key, "stock", -qty)  # decrement atomique
                pipe.hdel(cart_key, product_id)           # vidage du panier
                res = pipe.execute()                      # EXEC
                print(f"  Transaction OK - nouveau stock : {res[0]}")

                stream_id = self.r.xadd("orders:stream", {
                    "user_id": user_id,
                    "product_id": product_id,
                    "quantity": qty,
                    "status": "COMPLETED"
                })
                print(f"  Commande journalisee dans orders:stream [{stream_id}]")

                self.r.zincrby("sales:ranking", qty, f"product:{product_id}")
                print(f"  Classement des ventes mis a jour (product:{product_id})")
            else:
                pipe.unwatch()
                print("  Stock insuffisant - commande refusee.")
        except redis.WatchError:
            print("  Conflit de concurrence : le stock a change, transaction annulee.")
        finally:
            pipe.reset()

    # ------------------------------------------------------------------
    # 5. Classement temps reel -> SORTED SET
    # ------------------------------------------------------------------
    def get_top_products(self):
        print("\n=== 5. Top des ventes (Sorted Set) ===")
        top = self.r.zrevrange("sales:ranking", 0, 4, withscores=True)
        if not top:
            print("  (aucune vente enregistree)")
        for rank, (prod, score) in enumerate(top, start=1):
            print(f"  Rang {rank} : {prod} - {int(score)} vente(s)")

    # ------------------------------------------------------------------
    # 6. Rate limiting -> STRING + INCR + TTL
    # ------------------------------------------------------------------
    def check_rate_limit(self, client_ip, limit=100):
        print(f"\n=== 6. Rate limiting (IP {client_ip}) ===")
        key = f"rate:{client_ip}:api"
        requests = self.r.incr(key)
        if requests == 1:
            self.r.expire(key, 60)
        print(f"  Requetes dans la fenetre de 60 s : {requests}/{limit}")
        return requests <= limit

    # ------------------------------------------------------------------
    # 7. Cache de page -> STRING + TTL
    # ------------------------------------------------------------------
    def cache_page(self, page_key, html, ttl=300):
        print(f"\n=== 7. Cache de page ({page_key}) ===")
        self.r.set(f"page:{page_key}", html, ex=ttl)
        print(f"  Contenu en cache : {self.r.get(f'page:{page_key}')}")
        print(f"  Expire dans {self.r.ttl(f'page:{page_key}')} s")


if __name__ == "__main__":
    app = EcommerceRedisApp(host='127.0.0.1', port=6379)

    app.r.flushall()   # base propre avant la demonstration

    app.init_sample_data()
    app.manage_user_session("1001", "TOKEN_SECRET_123")
    app.manage_cart("1001", "2001", "2")
    app.execute_order_transaction("1001", "2001", 2)
    app.get_top_products()
    app.check_rate_limit("192.168.1.1")
    app.cache_page("product:2001", "<html>Fiche produit 2001</html>")

    print("\n=== Fin de la demonstration ===")
