import hashlib
import os
import re
import threading
import uuid

import psycopg2
import redis
from pgvector import Vector


EMBEDDING_DIMENSIONS = 384
DEFAULT_MODEL = "sentence-transformers/all-MiniLM-L6-v2"
DEFAULT_SIMILARITY_THRESHOLD = 0.92
DEFAULT_LOCK_TTL_SECONDS = 300
FINGERPRINT_PREFIX_PATTERN = re.compile(r"^[0-9a-f]{8,64}$")

RELEASE_LOCK_SCRIPT = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
"""

RENEW_LOCK_SCRIPT = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
return 0
"""

ERROR_TYPE_BY_CATEGORY = {
    "CORRUPT_JSON": "JSONDecodeError",
    "SEMANTIC_NEGATIVE_AMOUNT": "SemanticValidationError",
}


class DataOpsMemory:
    def __init__(
        self,
        redis_client=None,
        database_url=None,
        model_name=DEFAULT_MODEL,
        embedder=None,
    ):
        self.redis_client = (
            redis_client
            if redis_client is not None
            else redis.Redis.from_url(
                os.getenv("REDIS_URL", "redis://localhost:6379/0"),
                decode_responses=True,
            )
        )
        self.database_url = database_url or os.getenv(
            "CONTROL_DATABASE_URL",
            "postgresql://admin:password@127.0.0.1:15432/dataops",
        )
        self.model_name = model_name
        self.embedder = embedder
        self._model = None
        self._owned_locks = {}

    def ensure_schema(self):
        connection = psycopg2.connect(self.database_url)
        try:
            with connection:
                with connection.cursor() as cursor:
                    cursor.execute("CREATE EXTENSION IF NOT EXISTS vector")
                    cursor.execute(
                        """
                        CREATE TABLE IF NOT EXISTS error_memory (
                            id SERIAL PRIMARY KEY,
                            fingerprint VARCHAR(64) UNIQUE NOT NULL,
                            error_category VARCHAR(100) NOT NULL,
                            sanitized_summary TEXT NOT NULL,
                            embedding VECTOR(384) NOT NULL,
                            patch_code TEXT NOT NULL,
                            pr_url TEXT,
                            hit_count INT NOT NULL DEFAULT 1,
                            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                        )
                        """
                    )
                    cursor.execute(
                        """
                        CREATE INDEX IF NOT EXISTS idx_error_memory_embedding
                        ON error_memory
                        USING hnsw (embedding vector_cosine_ops)
                        """
                    )
        finally:
            connection.close()

    def get_fingerprint(self, dlq_event):
        raw_data = dlq_event.get("raw_data", {})
        schema_keys = (
            sorted(str(key) for key in raw_data.keys())
            if isinstance(raw_data, dict)
            else ["MALFORMED"]
        )
        category = str(dlq_event.get("error_category", "UNKNOWN"))
        error_type = self._get_error_type(dlq_event, category)
        signature = f"{category}|{','.join(schema_keys)}|{error_type}"
        return hashlib.sha256(signature.encode("utf-8")).hexdigest()

    def acquire_dedup_lock(
        self,
        fingerprint,
        ttl_seconds=DEFAULT_LOCK_TTL_SECONDS,
        token=None,
    ):
        if ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be greater than zero")
        lock_key = f"lock:fp:{fingerprint}"
        lock_token = token or uuid.uuid4().hex
        acquired = bool(
            self.redis_client.set(
                lock_key,
                lock_token,
                nx=True,
                ex=ttl_seconds,
            )
        )
        if acquired:
            self._owned_locks[fingerprint] = lock_token
        return acquired

    def release_dedup_lock(self, fingerprint, token=None):
        lock_token = token or self._owned_locks.get(fingerprint)
        if not lock_token:
            return False
        released = bool(
            self.redis_client.eval(
                RELEASE_LOCK_SCRIPT,
                1,
                f"lock:fp:{fingerprint}",
                lock_token,
            )
        )
        if released:
            self._owned_locks.pop(fingerprint, None)
        return released

    def renew_dedup_lock(
        self,
        fingerprint,
        token,
        ttl_seconds=DEFAULT_LOCK_TTL_SECONDS,
    ):
        if not isinstance(token, str) or not token:
            raise ValueError("A lock owner token is required")
        if ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be greater than zero")
        return bool(
            self.redis_client.eval(
                RENEW_LOCK_SCRIPT,
                1,
                f"lock:fp:{fingerprint}",
                token,
                int(ttl_seconds * 1000),
            )
        )

    def search_similar_fix(
        self,
        dlq_event,
        threshold=DEFAULT_SIMILARITY_THRESHOLD,
    ):
        if not 0 <= threshold <= 1:
            raise ValueError("threshold must be between 0 and 1")
        embedding = Vector(self._embed(self._build_sanitized_summary(dlq_event)))
        connection = self._connect_with_vector()
        try:
            with connection:
                with connection.cursor() as cursor:
                    cursor.execute(
                        """
                        SELECT fingerprint, patch_code,
                               1 - (embedding <=> %s) AS similarity
                        FROM error_memory
                        WHERE 1 - (embedding <=> %s) >= %s
                        ORDER BY embedding <=> %s
                        LIMIT 1
                        """,
                        (embedding, embedding, threshold, embedding),
                    )
                    row = cursor.fetchone()
                    if row is None:
                        return None
                    cursor.execute(
                        """
                        UPDATE error_memory
                        SET hit_count = hit_count + 1
                        WHERE fingerprint = %s
                        """,
                        (row[0],),
                    )
            return {
                "matched_fingerprint": row[0],
                "patch_code": row[1],
                "similarity": round(float(row[2]), 4),
            }
        finally:
            connection.close()

    def find_fingerprints_by_prefix(self, prefix):
        if (
            not isinstance(prefix, str)
            or not FINGERPRINT_PREFIX_PATTERN.fullmatch(prefix)
        ):
            raise ValueError(
                "Fingerprint prefix must contain 8 to 64 lowercase hex characters"
            )
        connection = psycopg2.connect(
            self.database_url,
            connect_timeout=3,
        )
        try:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT fingerprint
                    FROM error_memory
                    WHERE fingerprint LIKE %s
                    LIMIT 2
                    """,
                    (f"{prefix}%",),
                )
                return [row[0] for row in cursor.fetchall()]
        finally:
            connection.close()

    def save_resolved_fix(self, fingerprint, dlq_event, patch_code, pr_url=""):
        if not isinstance(patch_code, str) or not patch_code.strip():
            raise ValueError("patch_code must be a non-empty string")
        if not re.fullmatch(r"[0-9a-f]{64}", fingerprint):
            raise ValueError("fingerprint must be a full lowercase SHA-256 hash")

        category = str(dlq_event.get("error_category", "UNKNOWN"))
        summary = self._build_sanitized_summary(dlq_event)
        embedding = Vector(self._embed(summary))
        connection = self._connect_with_vector()
        try:
            with connection:
                with connection.cursor() as cursor:
                    cursor.execute(
                        """
                        INSERT INTO error_memory (
                            fingerprint, error_category, sanitized_summary,
                            embedding, patch_code, pr_url
                        )
                        VALUES (%s, %s, %s, %s, %s, %s)
                        ON CONFLICT (fingerprint) DO UPDATE
                        SET error_category = EXCLUDED.error_category,
                            sanitized_summary = EXCLUDED.sanitized_summary,
                            embedding = EXCLUDED.embedding,
                            patch_code = EXCLUDED.patch_code,
                            pr_url = EXCLUDED.pr_url,
                            hit_count = error_memory.hit_count + 1
                        """,
                        (
                            fingerprint,
                            category,
                            summary,
                            embedding,
                            patch_code,
                            pr_url or None,
                        ),
                    )
        finally:
            connection.close()

    def _build_sanitized_summary(self, dlq_event):
        raw_data = dlq_event.get("raw_data", {})
        keys = (
            sorted(str(key) for key in raw_data)
            if isinstance(raw_data, dict)
            else []
        )
        category = str(dlq_event.get("error_category", "UNKNOWN"))
        error_type = self._get_error_type(dlq_event, category)
        return f"Category: {category} | Error type: {error_type} | Columns: {keys}"

    def _get_error_type(self, dlq_event, category):
        supplied_type = dlq_event.get("error_type")
        if isinstance(supplied_type, str) and supplied_type:
            return supplied_type

        traceback_text = dlq_event.get("traceback", "")
        if isinstance(traceback_text, str):
            for line in reversed(traceback_text.splitlines()):
                match = re.match(r"^(?:[\w.]+\.)?([A-Za-z_]\w*):", line)
                if match:
                    return match.group(1)

        if category.startswith("SCHEMA_DRIFT_"):
            return "ValidationError"
        return ERROR_TYPE_BY_CATEGORY.get(category, "UnknownError")

    def _embed(self, text):
        if self.embedder is not None:
            embedding = self.embedder(text)
        else:
            if self._model is None:
                if os.name == "nt":
                    cache_root = "D:/ADP_Spark"
                elif os.path.isdir("/mnt/d"):
                    cache_root = "/mnt/d/ADP_Spark"
                else:
                    cache_root = os.path.join(
                        os.path.expanduser("~"),
                        ".cache",
                        "dataops",
                    )
                os.environ.setdefault(
                    "HF_HOME",
                    os.path.join(cache_root, "huggingface"),
                )
                os.environ.setdefault(
                    "TORCH_HOME",
                    os.path.join(cache_root, "torch"),
                )
                from sentence_transformers import SentenceTransformer

                self._model = SentenceTransformer(self.model_name, device="cpu")
            embedding = self._model.encode(
                text,
                normalize_embeddings=True,
                convert_to_numpy=True,
            )

        result = [float(value) for value in embedding]
        if len(result) != EMBEDDING_DIMENSIONS:
            raise ValueError(
                "Embedding model must return "
                f"{EMBEDDING_DIMENSIONS} dimensions; got {len(result)}"
            )
        return result

    def _connect_with_vector(self):
        from pgvector.psycopg2 import register_vector

        connection = psycopg2.connect(self.database_url)
        register_vector(connection)
        return connection


class LockHeartbeat:
    def __init__(
        self,
        memory,
        fingerprint,
        token,
        ttl_seconds=DEFAULT_LOCK_TTL_SECONDS,
        interval_seconds=None,
    ):
        if ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be greater than zero")
        self.memory = memory
        self.fingerprint = fingerprint
        self.token = token
        self.ttl_seconds = ttl_seconds
        self.interval_seconds = interval_seconds or max(1, ttl_seconds / 3)
        if self.interval_seconds >= ttl_seconds:
            raise ValueError("Heartbeat interval must be shorter than lock TTL")
        self._stop = threading.Event()
        self._thread = None
        self._error = None

    def __enter__(self):
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self._stop.set()
        self._thread.join()
        if self._error is not None and exc_type is None:
            raise RuntimeError("Lost ownership of the Phase 3 Redis lock") from self._error
        return False

    def _run(self):
        while not self._stop.wait(self.interval_seconds):
            try:
                renewed = self.memory.renew_dedup_lock(
                    self.fingerprint,
                    self.token,
                    ttl_seconds=self.ttl_seconds,
                )
                if not renewed:
                    self._error = RuntimeError(
                        "Redis lock owner token no longer matches"
                    )
                    self._stop.set()
            except Exception as exc:
                self._error = exc
                self._stop.set()
