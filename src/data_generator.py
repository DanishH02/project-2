"""
Generatore dati di test per simulare un sistema e-commerce
"""
import psycopg2
import random
import time
from datetime import datetime
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent))

from loguru import logger
from config import config


class DataGenerator:
    
    STATUSES = ['pending', 'processing', 'shipped', 'delivered', 'cancelled']
    CATEGORIES = ['Elettronica', 'Abbigliamento', 'Libri', 'Casa', 'Sport', 'Giochi']
    
    FIRST_NAMES = ['Mario', 'Giulia', 'Luca', 'Francesca', 'Alessandro', 'Sofia', 'Marco', 'Elena']
    LAST_NAMES = ['Rossi', 'Ferrari', 'Russo', 'Bianchi', 'Romano', 'Colombo', 'Ricci', 'Marino']
    
    PRODUCT_NAMES = {
        'Elettronica': ['Laptop', 'Smartphone', 'Tablet', 'Cuffie', 'Fotocamera'],
        'Abbigliamento': ['Maglietta', 'Jeans', 'Giacca', 'Scarpe', 'Cappello'],
        'Libri': ['Romanzo', 'Ricettario', 'Biografia', 'Manuale', 'Fumetto'],
        'Casa': ['Sedia', 'Tavolo', 'Lampada', 'Pianta', 'Tappeto'],
        'Sport': ['Pallone', 'Racchetta', 'Tappetino Yoga', 'Manubrio', 'Bici'],
        'Giochi': ['Action Figure', 'Gioco da Tavolo', 'Puzzle', 'Bambola', 'LEGO']
    }
    
    def __init__(self):
        self.conn = None
        self.connect()
        
    def connect(self):
        try:
            self.conn = psycopg2.connect(
                host=config.postgres_source.host,
                port=config.postgres_source.port,
                database=config.postgres_source.database,
                user=config.postgres_source.user,
                password=config.postgres_source.password
            )
            self.conn.autocommit = True
            logger.info("Connesso al database sorgente")
        except Exception as e:
            logger.error(f"Errore connessione database: {e}")
            raise
    
    def initialize_data(self):
        logger.info("Inizializzazione dati di base...")
        
        for _ in range(50):
            self.create_customer()
        
        for category in self.CATEGORIES:
            for product_name in self.PRODUCT_NAMES[category]:
                self.create_product(category, product_name)
        
        logger.info("Dati di base inizializzati")
    
    def create_customer(self):
        first = random.choice(self.FIRST_NAMES)
        last = random.choice(self.LAST_NAMES)
        email = f"{first.lower()}.{last.lower()}{random.randint(1, 999)}@example.com"
        
        cursor = self.conn.cursor()
        try:
            cursor.execute("""
                INSERT INTO customers (email, name, phone, address)
                VALUES (%s, %s, %s, %s)
                RETURNING customer_id
            """, (
                email,
                f"{first} {last}",
                f"+39-{random.randint(300, 399)}-{random.randint(1000000, 9999999)}",
                f"Via Roma {random.randint(1, 200)}, Milano"
            ))
            customer_id = cursor.fetchone()[0]
            logger.debug(f"Customer creato: {customer_id}")
            return customer_id
        except Exception as e:
            logger.error(f"Errore creazione customer: {e}")
        finally:
            cursor.close()
    
    def create_product(self, category, name):
        sku = f"{category[:3].upper()}-{name[:3].upper()}-{random.randint(1000, 9999)}"
        
        cursor = self.conn.cursor()
        try:
            cursor.execute("""
                INSERT INTO products (sku, name, description, price, stock_quantity, category)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (sku) DO NOTHING
                RETURNING product_id
            """, (
                sku,
                name,
                f"{category} - {name}",
                round(random.uniform(9.99, 999.99), 2),
                random.randint(0, 500),
                category
            ))
            result = cursor.fetchone()
            if result:
                logger.debug(f"Product creato: {result[0]}")
        except Exception as e:
            logger.error(f"Errore creazione product: {e}")
        finally:
            cursor.close()
    
    def create_order(self):
        cursor = self.conn.cursor()
        try:
            # Get random customer
            cursor.execute("SELECT customer_id FROM customers ORDER BY RANDOM() LIMIT 1")
            customer_id = cursor.fetchone()[0]
            
            # Get random products
            cursor.execute("""
                SELECT product_id, price 
                FROM products 
                WHERE stock_quantity > 0 
                ORDER BY RANDOM() 
                LIMIT %s
            """, (random.randint(1, 5),))
            products = cursor.fetchall()
            
            if not products:
                logger.warning("Nessun prodotto disponibile")
                return
            
            total = 0
            order_items = []
            for product_id, price in products:
                quantity = random.randint(1, 3)
                subtotal = price * quantity
                total += subtotal
                order_items.append((product_id, quantity, price, subtotal))
            
            # Create order
            cursor.execute("""
                INSERT INTO orders (customer_id, status, total_amount, shipping_address)
                VALUES (%s, %s, %s, %s)
                RETURNING order_id
            """, (
                customer_id,
                'pending',
                round(total, 2),
                f"Via Garibaldi {random.randint(1, 150)}, Roma"
            ))
            order_id = cursor.fetchone()[0]
            
            # Create order items
            for product_id, quantity, price, subtotal in order_items:
                cursor.execute("""
                    INSERT INTO order_items (order_id, product_id, quantity, unit_price, subtotal)
                    VALUES (%s, %s, %s, %s, %s)
                """, (order_id, product_id, quantity, price, subtotal))
                
                # Update stock
                cursor.execute("""
                    UPDATE products 
                    SET stock_quantity = stock_quantity - %s 
                    WHERE product_id = %s
                """, (quantity, product_id))
            
            logger.info(f"Order creato: {order_id} (€{total:.2f})")
            return order_id
            
        except Exception as e:
            logger.error(f"Errore creazione order: {e}")
        finally:
            cursor.close()
    
    def update_order_status(self):
        cursor = self.conn.cursor()
        try:
            cursor.execute("""
                SELECT order_id, status 
                FROM orders 
                WHERE status != 'delivered' AND status != 'cancelled'
                ORDER BY RANDOM() 
                LIMIT 1
            """)
            result = cursor.fetchone()
            
            if result:
                order_id, current_status = result
                next_status = self._get_next_status(current_status)
                
                cursor.execute("""
                    UPDATE orders 
                    SET status = %s 
                    WHERE order_id = %s
                """, (next_status, order_id))
                
                logger.info(f"Order {order_id}: {current_status} -> {next_status}")
        except Exception as e:
            logger.error(f"Errore update order: {e}")
        finally:
            cursor.close()
    
    def _get_next_status(self, current_status):
        status_flow = {
            'pending': random.choice(['processing', 'cancelled']),
            'processing': random.choice(['shipped', 'cancelled']),
            'shipped': 'delivered'
        }
        return status_flow.get(current_status, current_status)
    
    def update_product_price(self):
        cursor = self.conn.cursor()
        try:
            cursor.execute("""
                SELECT product_id, price, name
                FROM products 
                ORDER BY RANDOM() 
                LIMIT 1
            """)
            result = cursor.fetchone()
            
            if result:
                product_id, current_price, name = result
                # Cambio prezzo random ±20%
                change = random.uniform(-0.2, 0.2)
                new_price = round(current_price * (1 + change), 2)
                
                cursor.execute("""
                    UPDATE products 
                    SET price = %s 
                    WHERE product_id = %s
                """, (new_price, product_id))
                
                logger.info(f"Prodotto {name}: €{current_price:.2f} -> €{new_price:.2f}")
        except Exception as e:
            logger.error(f"Errore update product: {e}")
        finally:
            cursor.close()
    
    def delete_old_cancelled_orders(self):
        cursor = self.conn.cursor()
        try:
            cursor.execute("""
                DELETE FROM order_items 
                WHERE order_id IN (
                    SELECT order_id FROM orders 
                    WHERE status = 'cancelled' 
                    AND created_at < NOW() - INTERVAL '1 minute'
                    LIMIT 1
                )
            """)
            
            cursor.execute("""
                DELETE FROM orders 
                WHERE status = 'cancelled' 
                AND created_at < NOW() - INTERVAL '1 minute'
                LIMIT 1
            """)
            
            if cursor.rowcount > 0:
                logger.info(f"Eliminati {cursor.rowcount} ordini cancellati")
        except Exception as e:
            logger.error(f"Errore delete orders: {e}")
        finally:
            cursor.close()
    
    def run_simulation(self, duration_seconds=300, interval=2):
        logger.info(f"Avvio simulazione per {duration_seconds} secondi")
        
        start_time = time.time()
        operation_count = 0
        
        try:
            while time.time() - start_time < duration_seconds:
                # Distribuzione probabilità operazioni
                rand = random.random()
                
                if rand < 0.4:  # 40% - Nuovo order
                    self.create_order()
                elif rand < 0.7:  # 30% - Update order status
                    self.update_order_status()
                elif rand < 0.85:  # 15% - Update product price
                    self.update_product_price()
                elif rand < 0.95:  # 10% - Nuovo customer
                    self.create_customer()
                else:  # 5% - Delete cancelled orders
                    self.delete_old_cancelled_orders()
                
                operation_count += 1
                time.sleep(interval)
                
        except KeyboardInterrupt:
            logger.info("Simulazione interrotta dall'utente")
        finally:
            elapsed = time.time() - start_time
            logger.info(f"Simulazione completata: {operation_count} operazioni in {elapsed:.1f}s")
            self.close()
    
    def close(self):
        if self.conn:
            self.conn.close()
            logger.info("Connessione chiusa")


if __name__ == "__main__":
    logger.info("Avvio Data Generator")
    
    generator = DataGenerator()
    
    # Inizializza dati se il database è vuoto
    cursor = generator.conn.cursor()
    cursor.execute("SELECT COUNT(*) FROM customers")
    if cursor.fetchone()[0] == 0:
        generator.initialize_data()
    cursor.close()
    
    # Avvia simulazione continua
    generator.run_simulation(duration_seconds=600, interval=2)

