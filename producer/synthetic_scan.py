"""
Génère un scan de ports synthétique dans Kafka.

Le jeu de données CSE-CIC-IDS2018 ne contient aucune attaque étiquetée « scan de ports ».
Pour tester la règle correspondante, ce script fabrique le trafic d'un scanneur : une même
adresse source ouvre, très vite, une connexion courte vers un grand nombre de ports différents
d'une même machine. Les flux portent l'étiquette « PortScan-synthetic » (vérité terrain).

À lancer pendant que le producteur rejoue du trafic normal, par exemple :
  python producer/producer.py --date 2018-02-14 --start-time 05:00 --limit 90000
  python producer/synthetic_scan.py --ports 1000 --rate 100
"""

import argparse
import json
import random
import sys
import time
from datetime import datetime, timezone


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="network-flows")
    p.add_argument("--src-ip", default="172.31.66.6", help="adresse du scanneur")
    p.add_argument("--dst-ip", default="172.31.69.25", help="machine visée")
    p.add_argument("--ports", type=int, default=1000, help="nombre de ports balayés (à partir du port 1)")
    p.add_argument("--rate", type=int, default=100, help="ports testés par seconde")
    p.add_argument("--dry-run", action="store_true", help="affiche 3 flux au lieu d'envoyer")
    args = p.parse_args()
    sys.stdout.reconfigure(encoding="utf-8")

    def flow(port: int) -> dict:
        # un test de port = 1 paquet SYN envoyé, 1 réponse (RST ou SYN-ACK), quelques microsecondes
        return {"timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "dst_port": port, "protocol": 6, "flow_duration": float(random.randint(20, 400)),
                "tot_fwd_pkts": 1.0, "tot_bwd_pkts": 1.0,
                "totlen_fwd_pkts": 0.0, "totlen_bwd_pkts": 0.0,
                "src_ip": args.src_ip, "dst_ip": args.dst_ip, "label": "PortScan-synthetic",
                "event_time": datetime.now(timezone.utc).isoformat()}

    if args.dry_run:
        for port in (1, 2, 3):
            print(json.dumps(flow(port)))
        return

    from kafka import KafkaProducer
    producer = KafkaProducer(bootstrap_servers=args.bootstrap, acks="all", linger_ms=20)
    start = time.time()
    for i, port in enumerate(range(1, args.ports + 1), 1):
        producer.send(args.topic, key=str(port).encode(), value=json.dumps(flow(port)).encode("utf-8"))
        ahead = start + i / args.rate - time.time()
        if ahead > 0:
            time.sleep(ahead)
    producer.flush()
    producer.close()
    print(f"[scan] {args.ports} ports balayés depuis {args.src_ip} en {time.time() - start:.1f} s "
          f"({args.rate} ports/s)")


if __name__ == "__main__":
    main()
