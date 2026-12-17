"""
Producteur Kafka : rejoue les flux réseau nettoyés (Parquet) dans un topic Kafka,
dans l'ordre chronologique, à un débit réglable (flux par seconde).

Économe en mémoire (adapté aux ~16 millions de flux) : le Parquet est lu jour
par jour, seulement les colonnes utiles à la détection et à l'évaluation, puis
envoyé par paquets.

Exemples (depuis ta machine, Kafka lancé avec docker compose) :
  python producer/producer.py --rate 1000
  python producer/producer.py --rate 2000 --date 2018-02-14 --limit 100000
  python producer/producer.py --dry-run --limit 3      # test sans Kafka
  python producer/producer.py --date 2018-02-14 --start-time 01:55   # juste avant l'attaque SSH
"""

import argparse
import itertools
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq

# Colonnes envoyées : celles des règles de détection + l'étiquette (évaluation uniquement)
SEND_COLS = ["timestamp", "dst_port", "protocol", "flow_duration",
             "tot_fwd_pkts", "tot_bwd_pkts", "totlen_fwd_pkts", "totlen_bwd_pkts",
             "flow_byts_s", "flow_pkts_s",
             "syn_flag_cnt", "fin_flag_cnt", "rst_flag_cnt", "ack_flag_cnt",
             "src_ip", "src_port", "dst_ip", "label"]


def ml_features(path: str = "config/detection_rules.yaml") -> list[str]:
    """Colonnes lues par le modèle de Machine Learning (rules.ml_model.features du YAML)."""
    try:
        import yaml
        with open(path, encoding="utf-8") as f:
            return yaml.safe_load(f)["rules"]["ml_model"]["features"]
    except Exception as e:
        print(f"[producer] colonnes du modèle ML non lues ({type(e).__name__}) : le modèle n'aura pas ses données")
        return []


def list_dates(path: str) -> list[str]:
    """Jours disponibles, limités à la période de capture (ignore les dates invalides, ex. 1970)."""
    dates = (d.split("=", 1)[1] for d in os.listdir(path) if d.startswith("date="))
    return sorted(d for d in dates if d >= "2018-01-01")


def iter_flows(path: str, dates: list[str], chunk: int = 5000, start_time: str | None = None,
               limit: int | None = None, bucket_minutes: int = 15):
    """Génère les flux un par un, jour après jour, triés par heure.

    Économe en mémoire : la journée est lue par tranches de `bucket_minutes` minutes (filtre
    poussé dans la lecture du Parquet), chaque tranche étant triée avant l'envoi. Une journée
    entière n'est donc jamais chargée d'un coup (le 20/02 compte 7,9 millions de flux).
    Avec --start-time et --limit, seule la plage demandée est lue."""
    for d in dates:
        part = os.path.join(path, f"date={d}")
        schema = pq.read_schema(next(
            os.path.join(part, f) for f in os.listdir(part) if f.endswith(".parquet")))
        wanted = SEND_COLS + [c for c in ml_features() if c not in SEND_COLS]
        cols = [c for c in wanted if c in schema.names]
        ts_type = schema.field("timestamp").type

        # Pass 1 : la colonne des horodatages seule (quelques Mo) donne les bornes de lecture
        ts = ds.dataset(part, format="parquet").scanner(
            columns=["timestamp"], batch_readahead=1, fragment_readahead=1, use_threads=False
        ).to_table()["timestamp"]
        lower = upper = None
        if start_time:                                      # sauter le début de la journée
            lower = datetime.strptime(f"{d} {start_time}", "%Y-%m-%d %H:%M")
            if ts_type.tz:
                lower = lower.replace(tzinfo=timezone.utc)
            ts = ts.filter(pc.greater_equal(ts, pa.scalar(lower, type=ts_type)))
        if len(ts) == 0:
            print(f"[producer] jour {d} : aucun flux après {start_time}")
            continue
        if limit and len(ts) > limit:                       # borne haute : les `limit` premiers flux
            upper = pa.table({"t": ts}).sort_by("t")["t"][limit - 1].as_py()
            ts = ts.filter(pc.less_equal(ts, pa.scalar(upper, type=ts_type)))
        t_min, t_max = pc.min(ts).as_py(), pc.max(ts).as_py()
        print(f"[producer] jour {d} : {len(ts):,} flux de {t_min:%H:%M:%S} à {t_max:%H:%M:%S}")
        del ts

        # Pass 2 : lecture tranche par tranche, chaque tranche triée. Le scanner lit les fichiers
        # un par un, par petits lots, sans lecture anticipée : la mémoire reste de quelques
        # centaines de Mo quelle que soit la taille de la journée.
        dataset = ds.dataset(part, format="parquet")
        step = timedelta(minutes=bucket_minutes)
        b = t_min
        while b <= t_max:
            expr = (ds.field("timestamp") >= pa.scalar(b, type=ts_type)) & \
                   (ds.field("timestamp") < pa.scalar(b + step, type=ts_type))
            if upper is not None:
                expr = expr & (ds.field("timestamp") <= pa.scalar(upper, type=ts_type))
            table = dataset.scanner(columns=cols, filter=expr, batch_size=32768, batch_readahead=1,
                                    fragment_readahead=1, use_threads=False).to_table().sort_by("timestamp")
            if table.num_rows:
                txt = pc.utf8_slice_codeunits(               # "2018-02-14 10:15:32"
                    pc.strftime(table["timestamp"], format="%Y-%m-%d %H:%M:%S"), 0, 19)
                table = table.set_column(table.schema.get_field_index("timestamp"), "timestamp", txt)
                for batch in table.to_batches(max_chunksize=chunk):
                    for r in batch.to_pylist():
                        yield {k: v for k, v in r.items() if v is not None}
            b += step


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--input", default="data/processed/flows")
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="network-flows")
    p.add_argument("--rate", type=int, default=1000, help="flux par seconde")
    p.add_argument("--date", help="ne rejouer qu'un jour, ex. 2018-02-14")
    p.add_argument("--limit", type=int, help="nombre maximum de flux")
    p.add_argument("--start-time", help="heure de départ dans la journée (HH:MM), ex. 01:55")
    p.add_argument("--dry-run", action="store_true", help="affiche au lieu d'envoyer")
    args = p.parse_args()
    sys.stdout.reconfigure(encoding="utf-8")   # accents lisibles dans la console Windows

    dates = [args.date] if args.date else list_dates(args.input)
    print(f"[producer] {len(dates)} jour(s) à rejouer : {', '.join(dates)}")
    flows = iter_flows(args.input, dates, start_time=args.start_time, limit=args.limit)
    if args.limit:
        flows = itertools.islice(flows, args.limit)

    if args.dry_run:
        for r in itertools.islice(flows, 5):
            r["event_time"] = datetime.now(timezone.utc).isoformat()
            print(json.dumps(r))
        return

    from kafka import KafkaProducer
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        acks="all",            # fiabilité : message confirmé par le broker
        linger_ms=20,
        batch_size=64 * 1024,
    )

    tick = 0.1                                  # on envoie par paquets de 100 ms
    per_tick = max(1, int(args.rate * tick))
    sent, start, last_log = 0, time.time(), time.time()
    try:
        while True:
            batch = list(itertools.islice(flows, per_tick))
            if not batch:
                break
            now = datetime.now(timezone.utc).isoformat()
            for r in batch:
                r["event_time"] = now           # heure de rejeu (utilisée par le streaming)
                producer.send(args.topic, key=str(r["dst_port"]).encode(),
                              value=json.dumps(r).encode("utf-8"))
            sent += len(batch)
            # rythme calé sur l'heure de départ : un petit retard est rattrapé au paquet suivant ;
            # un gros retard (chargement d'une journée, pause) n'est pas rattrapé, pour ne pas
            # envoyer une rafale artificielle qui ressemblerait à une attaque
            ahead = start + sent / args.rate - time.time()
            if ahead > 0:
                time.sleep(ahead)
            elif ahead < -1:
                start = time.time() - sent / args.rate
            if time.time() - last_log >= 5:     # log toutes les 5 s
                last_log = time.time()
                print(f"[producer] {sent:,} flux envoyés — débit réel {sent / (last_log - start):,.0f} flux/s")
    except KeyboardInterrupt:
        print("\n[producer] arrêt demandé")
    finally:
        producer.flush()
        producer.close()
        total = time.time() - start
        print(f"[producer] terminé : {sent:,} flux en {total:.1f} s "
              f"({sent / max(total, 1e-9):,.0f} flux/s)")


if __name__ == "__main__":
    main()
