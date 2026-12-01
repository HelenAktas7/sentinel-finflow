import json
import random
import time
from datetime import datetime, timezone
from faker import Faker
from kafka import KafkaProducer

fake = Faker(['tr_TR', 'en_US'])

# Sabit test kart havuzu (Tekrar eden müşterileri ve fraud modellerini yakalamak için)
CARD_POOL = [f"card_{random.randint(1000, 9999)}_{random.randint(1000, 9999)}" for _ in range(30)]

CATEGORIES_AND_MERCHANTS = {
    "grocery": ["Migros", "CarrefourSA", "BIM", "A101"],
    "coffee": ["Starbucks", "EspressoLab", "Kahve Dunyasi"],
    "electronics": ["MediaMarkt", "Teknosa", "Apple Store", "Vatan"],
    "clothing": ["Zara", "H&M", "Mango", "Boyner"],
    "transport": ["Uber", "BiTaksi", "THY", "Pegasus"],
    "restaurant": ["Nusr-Et", "BigChefs", "Midpoint", "Burger King"]
}

CITIES = ["Istanbul", "Ankara", "Izmir", "Bursa", "Antalya"]
CARD_HOME_CITY = {card_id: random.choice(CITIES) for card_id in CARD_POOL}

def create_producer(bootstrap_servers='localhost:9092'):
    """Kafka Producer bağlantısını kurar (hata durumunda yeniden dener)."""
    print(f"[*] Kafka broker'ına bağlanılıyor ({bootstrap_servers})...")
    retries = 10
    while retries > 0:
        try:
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None
            )
            print("[+] Kafka bağlantısı başarılı!\n")
            return producer
        except Exception as e:
            print(f"[-] Kafka henüz hazır değil, bekleniyor ({e}). Kalan deneme: {retries}")
            time.sleep(3)
            retries -= 1
    raise RuntimeError("Kafka broker'a bağlanılamadı.")


def generate_normal_transaction(card_id=None):
    """Tipik günlük harcama işlemi üretir."""
    category = random.choice(list(CATEGORIES_AND_MERCHANTS.keys()))
    merchant = random.choice(CATEGORIES_AND_MERCHANTS[category])
    selected_card = card_id or random.choice(CARD_POOL)

    # Kategoriye göre makul harcama tutarları
    amount_ranges = {
        "coffee": (40.0, 250.0),
        "grocery": (150.0, 2500.0),
        "clothing": (350.0, 5000.0),
        "transport": (100.0, 3000.0),
        "restaurant": (200.0, 4000.0),
        "electronics": (1000.0, 15000.0)
    }
    min_a, max_a = amount_ranges.get(category, (50.0, 1000.0))
    amount = round(random.uniform(min_a, max_a), 2)

    return {
        "transaction_id": f"tx_{fake.uuid4()[:12]}",
        "card_id": selected_card,
        "amount": amount,
        "currency": "TRY",
        "merchant_name": merchant,
        "merchant_category": category,
        "location_city": CARD_HOME_CITY[selected_card],
        "location_country": "TR",
        "status": "APPROVED",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "fraud_tag": "NORMAL"
    }


def generate_fraud_scenario():
    """Kasıtlı olarak tespit edilecek şüpheli (fraud) işlem senaryoları üretir."""
    scenario_type = random.choice(["HIGH_AMOUNT_SPIKE", "VELOCITY_ATTACK", "IMPOSSIBLE_TRAVEL"])
    target_card = random.choice(CARD_POOL)
    tx_list = []

    if scenario_type == "HIGH_AMOUNT_SPIKE":
        # Senaryo 1: Olağandışı yüksek harcama (örn: 75.000 TL elektronik)
        tx = generate_normal_transaction(card_id=target_card)
        tx["merchant_category"] = "electronics"
        tx["merchant_name"] = "Luxury Electronics Hub"
        tx["amount"] = round(random.uniform(55000.0, 95000.0), 2)
        tx["fraud_tag"] = "SUSPICIOUS_HIGH_AMOUNT"
        tx_list.append(tx)

    elif scenario_type == "VELOCITY_ATTACK":
        # Senaryo 2: Aynı karttan peş peşe saniyeler içinde 4 harcama (Kart kopyalama / Bot saldırısı)
        for i in range(4):
            tx = generate_normal_transaction(card_id=target_card)
            tx["fraud_tag"] = "SUSPICIOUS_VELOCITY"
            tx["timestamp"] = datetime.now(timezone.utc).isoformat()
            tx_list.append(tx)

    elif scenario_type == "IMPOSSIBLE_TRAVEL":
        # Senaryo 3: 5 saniye arayla İstanbul ve Tokyo'dan harcama
        tx1 = generate_normal_transaction(card_id=target_card)
        tx1["location_city"] = "Istanbul"
        tx1["location_country"] = "TR"
        tx1["fraud_tag"] = "NORMAL"

        tx2 = generate_normal_transaction(card_id=target_card)
        tx2["location_city"] = "Tokyo"
        tx2["location_country"] = "JP"
        tx2["fraud_tag"] = "SUSPICIOUS_IMPOSSIBLE_TRAVEL"
        tx_list.extend([tx1, tx2])

    return tx_list


def main():
    topic_name = "transactions.raw"
    producer = create_producer()

    print(f"🚀 Canlı Finansal İşlem Akışı Başlatıldı!")
    print(f"📡 Hedef Kafka Topic: '{topic_name}'")
    print(f"⏹️  Durdurmak için Ctrl+C tuşlarına basın.\n" + "="*70)

    try:
        while True:
            # %15 ihtimalle fraud senaryosu, %85 ihtimalle normal harcama üret
            if random.random() < 0.15:
                transactions = generate_fraud_scenario()
            else:
                transactions = [generate_normal_transaction()]

            for tx in transactions:
                key = tx["card_id"]
                producer.send(topic_name, key=key, value=tx)
                
                # Konsol çıktısı
                tag = tx["fraud_tag"]
                if "SUSPICIOUS" in tag:
                    print(f"🚨 [ŞÜPHELİ/FRAUD] {tx['timestamp'][:19]} | Kart: {tx['card_id']} | Tutar: {tx['amount']:>8.2f} {tx['currency']} | {tx['merchant_name']} ({tx['location_city']}) -> {tag}")
                else:
                    print(f"✅ [NORMAL]       {tx['timestamp'][:19]} | Kart: {tx['card_id']} | Tutar: {tx['amount']:>8.2f} {tx['currency']} | {tx['merchant_name']} ({tx['location_city']})")

                # Hızlı ardışık akış simülasyonu
                time.sleep(random.uniform(0.1, 0.4))

            time.sleep(random.uniform(0.3, 0.8))

    except KeyboardInterrupt:
        print("\n[!] Simülatör durduruldu.")
    finally:
        producer.flush()
        producer.close()
        print("[*] Kafka bağlantısı kapatıldı.")


if __name__ == "__main__":
    main()
