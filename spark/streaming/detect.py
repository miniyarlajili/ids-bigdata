"""
Détection d'intrusions en temps réel avec Spark Structured Streaming.

Lit les flux réseau rejoués dans Kafka (topic network-flows), calcule des indicateurs
sur des fenêtres de temps glissantes et applique des règles à seuils :

  - DDoS / DoS   : trop de connexions ou de paquets/s vers un même port de destination ;
  - Force brute  : trop de connexions courtes vers FTP (21) ou SSH (22) ;
  - Scan de ports: trop de ports distincts visés par une même adresse source.

En complément, un modèle de Machine Learning (forêt aléatoire entraînée par
spark/batch/train_model.py) note chaque flux : si beaucoup de flux « suspects » visent
un même port dans la fenêtre et qu'aucune règle n'a déjà donné l'alerte, une alerte
« ML-Suspect » est émise. Sans modèle sur le disque, la détection tourne avec les règles seules.

Trois requêtes de streaming lisent le même topic :
  1. "ports"   : fenêtre glissante x port de destination -> règles DDoS/DoS et force brute
  2. "sources" : fenêtre glissante x adresse source      -> règle scan de ports
  3. "trafic"  : fenêtre fixe de 1 s                      -> trafic par seconde (tableau de bord)

L'étiquette "label" du jeu de données n'est JAMAIS utilisée par les règles : elle est
seulement recopiée (nombre de flux d'attaque, types d'attaque) pour l'évaluation.

Stockage (persistance polyglotte) :
  - Elasticsearch : recherche et tableau de bord Kibana (3 index) ;
  - Cassandra     : historique durable (trafic par seconde, alertes par type et par port) ;
  - Redis         : état temps réel (dernières alertes, compteurs, seuils actifs, anti-doublons) ;
  - Kafka         : chaque nouvelle alerte est aussi publiée dans le topic ids-alerts.
Cassandra et Redis sont facultatifs : s'ils sont arrêtés, la détection continue sans eux.

Fiabilité : offsets Kafka et état des fenêtres sauvegardés dans des checkpoints ;
chaque document Elasticsearch a un identifiant déterministe (fenêtre + clé), donc
rejouer un micro-batch après une panne remplace les documents au lieu de les dupliquer.

Lancement (Kafka, Spark et Elasticsearch démarrés avec docker compose) :
  docker compose exec spark-master spark-submit --master spark://spark-master:7077 \
      spark/streaming/detect.py
Options utiles :
  --sink console        affiche les alertes au lieu de les envoyer à Elasticsearch
  --starting-offsets earliest   relit tout le topic au premier lancement
  --reset               efface les checkpoints (repartir de zéro)
  --no-nosql            n'écrit pas dans Cassandra ni Redis
  --no-ml               n'utilise pas le modèle de Machine Learning (règles seules)
  --replay-rate 2000    débit de rejeu (remplace replay_rate du fichier YAML)
  --checkpoints DIR     dossier des checkpoints (par défaut : streaming.checkpoint_dir du YAML)
"""

import argparse
import json
import os
import shutil
import time
from datetime import datetime, timezone

import yaml
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

# Message JSON envoyé par producer/producer.py
FLOW_SCHEMA = T.StructType([
    T.StructField("timestamp", T.StringType()),        # heure d'origine (2018)
    T.StructField("event_time", T.StringType()),       # heure du rejeu (utilisée pour les fenêtres)
    T.StructField("dst_port", T.IntegerType()),
    T.StructField("protocol", T.IntegerType()),
    T.StructField("flow_duration", T.DoubleType()),    # microsecondes
    T.StructField("tot_fwd_pkts", T.DoubleType()),
    T.StructField("tot_bwd_pkts", T.DoubleType()),
    T.StructField("totlen_fwd_pkts", T.DoubleType()),
    T.StructField("totlen_bwd_pkts", T.DoubleType()),
    T.StructField("src_ip", T.StringType()),
    T.StructField("dst_ip", T.StringType()),
    T.StructField("label", T.StringType()),            # évaluation uniquement
])

ISO = "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"   # format de date compris par Elasticsearch


# ---------------------------------------------------------------- configuration
def load_config(path: str, replay_rate: int | None = None) -> dict:
    with open(path, encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    if replay_rate:
        cfg["replay_rate"] = replay_rate
    scale = cfg.get("replay_rate", 1000) / cfg.get("reference_rate", 1000)
    r = cfg["rules"]
    # seuils effectifs, mis à l'échelle du débit de rejeu
    cfg["thr"] = {
        "pps": r["ddos_dos"]["max_packets_per_second"] * scale,
        "conn": r["ddos_dos"]["max_connections_per_window"] * scale,
        "short": r["brute_force"]["max_short_connections_per_window"] * scale,
        "ports": r["port_scan"]["max_distinct_ports"] * scale,
        "suspect": r.get("ml_model", {}).get("min_suspect_flows", 30) * scale,
    }
    cfg["window_seconds"] = int(cfg["window"]["duration"].split()[0])
    return cfg


# ---------------------------------------------------------------- sorties
def parse_ts(value: str) -> datetime:
    """'2026-12-01T10:00:00.000Z' -> datetime (UTC)."""
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


class Sink:
    """Envoie les résultats vers Elasticsearch, Cassandra, Redis et Kafka (ou les affiche en mode console)."""

    def __init__(self, cfg: dict, mode: str, nosql: bool = True, spark=None):
        self.cfg, self.mode, self.es_cfg, self.spark = cfg, mode, cfg["elasticsearch"], spark
        self.seen_alerts = set()   # mode console : chaque alerte n'est affichée qu'une fois
        self.published = set()     # alertes déjà publiées dans Kafka (depuis le démarrage)
        self.cass = self.redis = None
        if mode == "es":
            from elasticsearch import Elasticsearch, helpers
            self.helpers = helpers
            self.es = Elasticsearch(f"http://{self.es_cfg['host']}:{self.es_cfg['port']}",
                                    request_timeout=30, retry_on_timeout=True, max_retries=5)
            for attempt in range(30):          # Elasticsearch met 1 à 2 min à démarrer après docker compose up
                try:
                    self.create_indices()
                    break
                except Exception as e:
                    if attempt == 29:
                        raise
                    print(f"[es] pas encore disponible ({type(e).__name__}), nouvel essai dans 5 s")
                    time.sleep(5)
            if nosql:
                self.connect_cassandra()
                self.connect_redis()

    # ------------------------------------------------------------ Elasticsearch
    def create_indices(self):
        common = {"window_start": {"type": "date"}, "window_end": {"type": "date"},
                  "processed_at": {"type": "date"}, "last_event_time": {"type": "date"},
                  "dst_port": {"type": "integer"}, "src_ip": {"type": "keyword"},
                  "attack_labels": {"type": "keyword"}, "alert_type": {"type": "keyword"},
                  "severity": {"type": "keyword"}, "metric": {"type": "keyword"},
                  "alert_id": {"type": "keyword"}}
        for key in ("traffic_index", "ports_index", "alerts_index"):
            name = self.es_cfg[key]
            if not self.es.indices.exists(index=name):
                self.es.indices.create(index=name, mappings={"properties": common},
                                       settings={"number_of_replicas": 0, "refresh_interval": "1s"})
                print(f"[es] index {name} créé")

    # ------------------------------------------------------------ Cassandra (historique)
    def connect_cassandra(self):
        c = self.cfg["cassandra"]
        try:
            from cassandra.cluster import Cluster
            from cassandra.concurrent import execute_concurrent_with_args
            self.cass_exec = execute_concurrent_with_args
            session = Cluster([c["host"]], port=c["port"], connect_timeout=10).connect(c["keyspace"])
            self.cass_traffic = session.prepare(
                "INSERT INTO traffic_by_window (day, window_start, window_end, flows, packets, bytes, "
                "packets_per_sec, distinct_ports, short_flows) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)")
            self.cass_by_type = session.prepare(
                "INSERT INTO alerts_by_type (alert_type, day, alert_time, alert_id, dst_port, src_ip, "
                "severity, metric_value, threshold, window_start, window_end) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")
            self.cass_by_port = session.prepare(
                "INSERT INTO alerts_by_port (dst_port, day, alert_time, alert_id, alert_type, severity, "
                "metric_value, threshold) VALUES (?, ?, ?, ?, ?, ?, ?, ?)")
            self.cass = session
            print(f"[cassandra] connecté au keyspace {c['keyspace']}")
        except Exception as e:   # base arrêtée ou schéma absent : la détection continue sans elle
            print(f"[cassandra] indisponible, écriture désactivée ({type(e).__name__}: {e})")

    def cassandra_traffic(self, docs):
        # La clé primaire (day, window_start) rend l'écriture idempotente : un rejeu remplace la ligne.
        # La fenêtre dure 1 s, donc le nombre de paquets est aussi le débit en paquets/s.
        rows = []
        for d in docs:
            ws, we = parse_ts(d["window_start"]), parse_ts(d["window_end"])
            rows.append((ws.date(), ws, we, int(d["flows"]), int(d["packets"]), int(d["bytes"]),
                         float(d["packets"]), int(d["distinct_ports"]), int(d["short_flows"] or 0)))
        self.cass_exec(self.cass, self.cass_traffic, rows, concurrency=20)

    def cassandra_alerts(self, alerts):
        by_type, by_port = [], []
        for a in alerts:
            t, ws, we = parse_ts(a["alert_time"]), parse_ts(a["window_start"]), parse_ts(a["window_end"])
            by_type.append((a["alert_type"], t.date(), t, a["alert_id"], a["dst_port"], a["src_ip"],
                            a["severity"], a["metric_value"], a["threshold"], ws, we))
            if a["dst_port"] is not None:
                by_port.append((a["dst_port"], t.date(), t, a["alert_id"], a["alert_type"],
                                a["severity"], a["metric_value"], a["threshold"]))
        self.cass_exec(self.cass, self.cass_by_type, by_type, concurrency=20)
        if by_port:
            self.cass_exec(self.cass, self.cass_by_port, by_port, concurrency=20)

    # ------------------------------------------------------------ Redis (état temps réel)
    def connect_redis(self):
        c = self.cfg["redis"]
        try:
            import redis
            r = redis.Redis(host=c["host"], port=c["port"], decode_responses=True,
                            socket_connect_timeout=5, socket_timeout=5)
            r.ping()
            # seuils actifs, lisibles par n'importe quelle autre application
            r.hset(c["thresholds_key"], mapping={
                "packets_per_second": self.cfg["thr"]["pps"],
                "connections_per_window": self.cfg["thr"]["conn"],
                "short_connections_per_window": self.cfg["thr"]["short"],
                "distinct_ports": self.cfg["thr"]["ports"],
                "ml_suspect_flows": self.cfg["thr"]["suspect"],
                "replay_rate": self.cfg["replay_rate"], "updated_at": now_iso()})
            self.redis = r
            print("[redis] connecté, seuils actifs publiés dans", c["thresholds_key"])
        except Exception as e:
            print(f"[redis] indisponible, écriture désactivée ({type(e).__name__}: {e})")

    def redis_alerts(self, alerts):
        """Dernières alertes et compteurs. SET NX = anti-doublons : une alerte recalculée
        (fenêtre mise à jour, rejeu après panne) n'est comptée qu'une seule fois."""
        c = self.cfg["redis"]
        pipe = self.redis.pipeline(transaction=False)
        for a in alerts:
            pipe.set(f"{c['dedup_prefix']}{a['alert_id']}", 1, nx=True, ex=c["dedup_ttl_seconds"])
        is_new = pipe.execute()
        pipe = self.redis.pipeline(transaction=False)
        for a, new in zip(alerts, is_new):
            if new:
                pipe.lpush(c["latest_alerts_key"], json.dumps(a, ensure_ascii=False))
                pipe.hincrby(c["counters_key"], a["alert_type"], 1)
                pipe.hincrby(c["counters_key"], "total", 1)
        pipe.ltrim(c["latest_alerts_key"], 0, c["latest_alerts_max"] - 1)
        pipe.execute()

    def redis_traffic(self, docs):
        last = max(docs, key=lambda d: d["window_start"])
        self.redis.hset(self.cfg["redis"]["traffic_key"], mapping={
            "window_start": last["window_start"], "flows_per_sec": last["flows"],
            "packets_per_sec": last["packets"], "attack_flows": last["attack_flows"] or 0,
            "latency_s": last["latency_s"], "updated_at": last["processed_at"]})

    # ------------------------------------------------------------ Kafka (diffusion des alertes)
    def kafka_alerts(self, alerts):
        new = [a for a in alerts if a["alert_id"] not in self.published]
        if not new:
            return
        k = self.cfg["kafka"]
        (self.spark.createDataFrame([(a["alert_id"], json.dumps(a, ensure_ascii=False)) for a in new],
                                    "key string, value string")
             .write.format("kafka").option("kafka.bootstrap.servers", k["bootstrap_servers"])
             .option("topic", k["alerts_topic"]).save())
        self.published.update(a["alert_id"] for a in new)
        if len(self.published) > 100000:
            self.published.clear()

    # ------------------------------------------------------------ point d'entrée
    def send(self, index_key: str, docs: list[dict], id_field: str):
        if not docs:
            return
        if self.mode == "console":
            if index_key == "alerts_index":
                for d in docs:
                    if d["alert_id"] in self.seen_alerts:
                        continue
                    self.seen_alerts.add(d["alert_id"])
                    print(f"  ALERTE {d['alert_type']:<11} {d['severity']:<8} "
                          f"fenêtre {d['window_start'][11:19]}-{d['window_end'][11:19]} "
                          f"{'port ' + str(d['dst_port']) if d.get('dst_port') is not None else 'source ' + str(d.get('src_ip'))}"
                          f"  {d['metric']}={d['metric_value']:,.0f} (seuil {d['threshold']:,.0f})"
                          f"  latence {d['latency_s']:.1f} s"
                          f"  [vérité terrain : {d['attack_flows']} flux d'attaque {d['attack_labels']}]")
            return
        actions = ({"_index": self.es_cfg[index_key], "_id": d[id_field], "_source": d} for d in docs)
        self.helpers.bulk(self.es, actions, chunk_size=1000)
        # Les autres stockages ne doivent jamais bloquer la détection : une erreur est signalée, pas propagée
        for name, enabled, action in [
                ("cassandra", self.cass and index_key == "traffic_index", self.cassandra_traffic),
                ("cassandra", self.cass and index_key == "alerts_index", self.cassandra_alerts),
                ("redis", self.redis and index_key == "traffic_index", self.redis_traffic),
                ("redis", self.redis and index_key == "alerts_index", self.redis_alerts),
                ("kafka", index_key == "alerts_index", self.kafka_alerts)]:
            if enabled:
                try:
                    action(docs)
                except Exception as e:
                    print(f"[{name}] écriture échouée ({type(e).__name__}: {e})")


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def latency(processed_at: str, last_event: str) -> float:
    return round((datetime.fromisoformat(processed_at)
                  - datetime.fromisoformat(last_event.replace("Z", "+00:00"))).total_seconds(), 3)


def with_window_strings(df: DataFrame) -> DataFrame:
    return (df.withColumn("window_start", F.date_format("window.start", ISO))
              .withColumn("window_end", F.date_format("window.end", ISO))
              .withColumn("last_event_time", F.date_format("last_event", ISO)))


def make_alert(cfg, rule, row, key, metric, value, threshold, processed_at):
    alert_type = {"ddos_dos": "DDoS/DoS", "brute_force": "BruteForce", "port_scan": "PortScan",
                  "ml_model": "ML-Suspect"}[rule]
    return {
        "alert_id": f"{rule}|{key}|{row['window_start']}",   # déterministe : pas de doublon au rejeu
        "alert_type": alert_type,
        "severity": cfg["rules"][rule]["severity"],
        "alert_time": row["window_end"],
        "window_start": row["window_start"], "window_end": row["window_end"],
        "dst_port": row["dst_port"] if "dst_port" in row else None,
        "src_ip": row["src_ip"] if "src_ip" in row else None,
        "metric": metric, "metric_value": float(value), "threshold": float(threshold),
        "flows": row["flows"], "attack_flows": row["attack_flows"],
        "attack_labels": row["attack_labels"],
        "processed_at": processed_at,
        "last_event_time": row["last_event_time"],
        "latency_s": latency(processed_at, row["last_event_time"]),
    }


# ---------------------------------------------------------------- traitement des micro-batchs
def process_ports(cfg, sink):
    """Règles DDoS/DoS et force brute, puis modèle ML, sur les agrégats (fenêtre, port de destination)."""
    thr, rules = cfg["thr"], cfg["rules"]
    ml_on = cfg["ml_active"]
    ml_ratio = rules.get("ml_model", {}).get("min_suspect_ratio", 0.2)
    bf_ports = rules["brute_force"]["target_ports"]
    top_n = cfg["streaming"]["top_ports_per_window"]
    win_s = cfg["window_seconds"]

    def handler(batch: DataFrame, batch_id: int):
        df = with_window_strings(batch).withColumn("packets_per_sec", F.col("packets") / win_s)
        rank = F.row_number().over(Window.partitionBy("window_start").orderBy(F.desc("flows")))
        # On ne rapatrie que les lignes utiles : ports les plus actifs, candidats aux règles,
        # et ports qui reçoivent des flux d'attaque (nécessaires pour l'évaluation)
        rows = (df.withColumn("rank", rank)
                  .filter((F.col("rank") <= top_n) | (F.col("attack_flows") > 0)
                          | (F.col("flows") >= thr["conn"]) | (F.col("packets_per_sec") >= thr["pps"])
                          | (F.col("dst_port").isin(bf_ports) & (F.col("short_flows") >= thr["short"]))
                          | (F.col("suspect_flows") >= thr["suspect"]))
                  .drop("window", "last_event", "rank")
                  .collect())
        processed_at = now_iso()
        docs, alerts = [], []
        for r in rows:
            row = r.asDict()
            alert = None
            # La force brute est prioritaire sur ses ports : sinon elle déclencherait aussi la règle DoS
            if (rules["brute_force"]["enabled"] and row["dst_port"] in bf_ports
                    and row["short_flows"] >= thr["short"]):
                alert = make_alert(cfg, "brute_force", row, row["dst_port"], "short_connections",
                                   row["short_flows"], thr["short"], processed_at)
            elif rules["ddos_dos"]["enabled"] and row["packets_per_sec"] >= thr["pps"]:
                alert = make_alert(cfg, "ddos_dos", row, row["dst_port"], "packets_per_second",
                                   row["packets_per_sec"], thr["pps"], processed_at)
            elif rules["ddos_dos"]["enabled"] and row["flows"] >= thr["conn"]:
                alert = make_alert(cfg, "ddos_dos", row, row["dst_port"], "connections",
                                   row["flows"], thr["conn"], processed_at)
            # Le modèle ML ne parle que si aucune règle n'a déjà donné l'alerte : on voit ainsi
            # exactement ce qu'il apporte en plus des règles
            elif (ml_on and row["suspect_flows"] >= thr["suspect"]
                    and row["suspect_flows"] >= ml_ratio * row["flows"]):
                alert = make_alert(cfg, "ml_model", row, row["dst_port"], "suspect_flows",
                                   row["suspect_flows"], thr["suspect"], processed_at)
            if alert:
                alerts.append(alert)
            row.update({
                "doc_id": f"{row['window_start']}|{row['dst_port']}",
                "flows_per_sec": row["flows"] / win_s,
                "alert_type": alert["alert_type"] if alert else None,
                "processed_at": processed_at,
                "latency_s": latency(processed_at, row["last_event_time"]),
            })
            docs.append(row)
        sink.send("ports_index", docs, "doc_id")
        sink.send("alerts_index", alerts, "alert_id")
        if alerts or batch_id % 10 == 0:
            print(f"[ports] batch {batch_id} : {len(docs)} lignes, {len(alerts)} alerte(s)")

    return handler


def process_sources(cfg, sink):
    """Règle scan de ports sur les agrégats (fenêtre, adresse source)."""
    thr = cfg["thr"]

    def handler(batch: DataFrame, batch_id: int):
        if not cfg["rules"]["port_scan"]["enabled"]:
            return
        rows = (with_window_strings(batch.filter(F.col("distinct_ports") >= thr["ports"]))
                .drop("window", "last_event").collect())
        processed_at = now_iso()
        alerts = [make_alert(cfg, "port_scan", r.asDict(), r["src_ip"], "distinct_ports",
                             r["distinct_ports"], thr["ports"], processed_at) for r in rows]
        sink.send("alerts_index", alerts, "alert_id")
        if alerts:
            print(f"[sources] batch {batch_id} : {len(alerts)} alerte(s) scan de ports")

    return handler


def process_traffic(cfg, sink):
    """Trafic global seconde par seconde (courbe du tableau de bord, mesure du débit et de la latence)."""

    def handler(batch: DataFrame, batch_id: int):
        rows = (with_window_strings(batch).drop("window", "last_event").collect())
        processed_at = now_iso()
        docs = []
        for r in rows:
            d = r.asDict()
            d.update({"doc_id": d["window_start"], "processed_at": processed_at,
                      "latency_s": latency(processed_at, d["last_event_time"])})
            docs.append(d)
        sink.send("traffic_index", docs, "doc_id")
        if docs and batch_id % 10 == 0:
            last = max(docs, key=lambda d: d["window_start"])
            print(f"[trafic] batch {batch_id} : {last['flows']:,} flux/s, "
                  f"latence {last['latency_s']:.1f} s")

    return handler


# ---------------------------------------------------------------- modèle de Machine Learning
def load_model(cfg, enabled: bool):
    """Charge la forêt aléatoire entraînée par spark/batch/train_model.py (None si absente ou désactivée)."""
    ml = cfg["rules"].get("ml_model", {})
    if not enabled or not ml.get("enabled"):
        print("[ml] modèle désactivé : règles seules")
        return None
    try:
        model = PipelineModel.load(ml["model_path"])
        print(f"[ml] modèle chargé depuis {ml['model_path']} ({len(ml['features'])} colonnes, "
              f"flux suspect si probabilité >= {ml['min_probability']})")
        return model
    except Exception as e:   # pas encore entraîné : la détection continue avec les règles
        print(f"[ml] modèle indisponible, règles seules ({type(e).__name__})")
        return None


def clean_feature(name: str):
    """Même nettoyage qu'à l'entraînement : vide, NaN ou infini -> 0."""
    c = F.col(name).cast("double")
    return F.when(c.isNull() | F.isnan(c) | c.isin(float("inf"), float("-inf")), F.lit(0.0)).otherwise(c)


def add_suspect_flag(flows: DataFrame, model, cfg) -> DataFrame:
    """Ajoute is_suspect (0/1) : 1 si le modèle donne une probabilité d'attaque >= min_probability."""
    if model is None:
        return flows.withColumn("is_suspect", F.lit(0))
    ml = cfg["rules"]["ml_model"]
    for c in ml["features"]:
        flows = flows.withColumn(c, clean_feature(c))
    return (model.transform(flows)
            .withColumn("is_suspect",
                        (vector_to_array(F.col("probability"))[1] >= ml["min_probability"]).cast("int"))
            .drop("features", "rawPrediction", "probability", "prediction"))


# ---------------------------------------------------------------- programme principal
def main():
    p = argparse.ArgumentParser()
    p.add_argument("--config", default="/opt/project/config/detection_rules.yaml")
    p.add_argument("--sink", choices=["es", "console"], default="es")
    p.add_argument("--starting-offsets", default="latest", choices=["latest", "earliest"],
                   help="où commencer au PREMIER lancement (ensuite : reprise au checkpoint)")
    p.add_argument("--reset", action="store_true", help="efface les checkpoints avant de démarrer")
    p.add_argument("--no-nosql", action="store_true", help="ne pas écrire dans Cassandra ni Redis")
    p.add_argument("--no-ml", action="store_true", help="ne pas utiliser le modèle de Machine Learning")
    p.add_argument("--replay-rate", type=int, help="débit de rejeu en flux/s (remplace replay_rate du YAML)")
    p.add_argument("--checkpoints", help="dossier des checkpoints (remplace streaming.checkpoint_dir du YAML)")
    args = p.parse_args()

    cfg = load_config(args.config, args.replay_rate)
    st, win, k = cfg["streaming"], cfg["window"], cfg["kafka"]
    print(f"[config] seuils effectifs (débit {cfg['replay_rate']} flux/s) : {cfg['thr']}")

    checkpoints = os.path.join(args.checkpoints or st["checkpoint_dir"], args.sink)
    if args.reset:
        shutil.rmtree(checkpoints, ignore_errors=True)

    spark = (SparkSession.builder.appName("IDS-streaming-detect")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", st["shuffle_partitions"])
             # nombre de micro-lots d'état conservés dans les checkpoints (100 par défaut) :
             # 10 suffisent pour reprendre après une panne et divisent l'espace disque par 10
             .config("spark.sql.streaming.minBatchesToRetain", st.get("min_batches_to_retain", 10))
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    model = load_model(cfg, not args.no_ml)
    cfg["ml_active"] = model is not None
    sink = Sink(cfg, args.sink, nosql=not args.no_nosql, spark=spark)

    # Le message Kafka contient aussi les colonnes lues par le modèle (rules.ml_model.features)
    known = {f.name for f in FLOW_SCHEMA.fields}
    schema = T.StructType(FLOW_SCHEMA.fields + [
        T.StructField(c, T.DoubleType())
        for c in cfg["rules"].get("ml_model", {}).get("features", []) if c not in known])

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", k["bootstrap_servers"])
           .option("subscribe", k["flows_topic"])
           .option("startingOffsets", args.starting_offsets)
           .option("maxOffsetsPerTrigger", st["max_offsets_per_trigger"])
           .load())

    short_us = cfg["rules"]["brute_force"]["short_flow_duration_us"]
    flows = (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("f"))
                .select("f.*")
                .withColumn("event_time", F.col("event_time").cast("timestamp"))
                .filter(F.col("event_time").isNotNull() & F.col("dst_port").isNotNull())
                .withColumn("packets", F.coalesce(F.col("tot_fwd_pkts"), F.lit(0.0))
                            + F.coalesce(F.col("tot_bwd_pkts"), F.lit(0.0)))
                .withColumn("bytes", F.coalesce(F.col("totlen_fwd_pkts"), F.lit(0.0))
                            + F.coalesce(F.col("totlen_bwd_pkts"), F.lit(0.0)))
                .withColumn("is_short", (F.col("flow_duration") < short_us).cast("int"))
                .withColumn("is_attack", (F.col("label") != "Benign").cast("int"))
                .withColumn("attack_label", F.when(F.col("is_attack") == 1, F.col("label"))))
    flows = add_suspect_flag(flows, model, cfg).withWatermark("event_time", win["watermark"])

    # Indicateurs communs ; "attack_*" = vérité terrain, pour l'évaluation seulement
    def common_aggs():
        return [F.count(F.lit(1)).alias("flows"),
                F.sum("is_attack").alias("attack_flows"),
                F.collect_set("attack_label").alias("attack_labels"),
                F.sum("is_suspect").alias("suspect_flows"),   # flux jugés suspects par le modèle ML
                F.max("event_time").alias("last_event")]

    sliding = F.window("event_time", win["duration"], win["slide"])
    by_port = (flows.groupBy(sliding, "dst_port")
                    .agg(*common_aggs(),
                         F.sum("packets").alias("packets"),
                         F.sum("bytes").alias("bytes"),
                         F.sum("is_short").alias("short_flows")))
    by_source = (flows.filter(F.col("src_ip").isNotNull())
                      .groupBy(sliding, "src_ip")
                      .agg(*common_aggs(), F.approx_count_distinct("dst_port").alias("distinct_ports")))
    per_second = (flows.groupBy(F.window("event_time", "1 second"))
                       .agg(*common_aggs(),
                            F.sum("packets").alias("packets"),
                            F.sum("bytes").alias("bytes"),
                            F.sum("is_short").alias("short_flows"),
                            F.approx_count_distinct("dst_port").alias("distinct_ports")))

    queries = [("ports", by_port, process_ports(cfg, sink)),
               ("sources", by_source, process_sources(cfg, sink)),
               ("trafic", per_second, process_traffic(cfg, sink))]
    for name, df, handler in queries:
        (df.writeStream.queryName(name)
           .outputMode("update")      # résultats dès chaque micro-batch : faible latence
           .foreachBatch(handler)
           .option("checkpointLocation", os.path.join(checkpoints, name))
           .trigger(processingTime=st["trigger"])
           .start())
    print(f"[detect] {len(queries)} requêtes démarrées, sortie = {args.sink}, "
          f"checkpoints = {checkpoints}")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
