"""Налаштування з середовища. Значення за замовчуванням збігаються з docker-compose.yml."""
import os
from pathlib import Path

VAR = Path(os.getenv("VAR_DIR", "var"))
MONGO_NODES = os.getenv("MONGO_NODES", "mongodb://mongo1:27017,mongodb://mongo2:27017,mongodb://mongo3:27017").split(",")
OPENSEARCH_URL = os.getenv("OPENSEARCH_URL", "http://opensearch:9200")
GRAPH_URL = os.getenv("GRAPH_URL", "redis://graph:6379")
QUEUE_URL = os.getenv("QUEUE_URL", "redis://queue:6379")
CACHE_URL = os.getenv("CACHE_URL", "redis://cache:6379")
BACKEND_URL = os.getenv("BACKEND_URL", "http://backend:8000")
INGEST_URL = os.getenv("INGEST_URL", "http://ingest:8001")

CACHE_TTL = int(os.getenv("CACHE_TTL", "120"))        # с, результати пошуку
CACHE_TTL_EMPTY = int(os.getenv("CACHE_TTL_EMPTY", "20"))
QUEUE_LIMIT = int(os.getenv("QUEUE_LIMIT", "100000"))  # курсів в одній черзі
REPLICATION = os.getenv("REPLICATION", "2") == "2"     # копія кожного шарду на сусідньому вузлі

NODES = [f"node{i + 1}" for i in range(len(MONGO_NODES))]
QUEUES = [*NODES, "search", "graph"]
QUEUE_TITLES = {**{n: f"Вузол {i + 1}" for i, n in enumerate(NODES)}, "search": "Пошук", "graph": "Граф"}
