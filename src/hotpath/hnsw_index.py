"""In-process HNSW vector index kept in sync via MongoDB Change Streams + Kafka."""

import threading
import hnswlib
import numpy as np


class HNSWMemoryIndex:
    """Thread-safe cosine-similarity HNSW index with brute-force exact evaluation helper."""

    def __init__(
        self,
        dim: int = 128,
        max_elements: int = 100_000,
        ef_construction: int = 128,
        M: int = 16,
        ef_search: int = 64,
    ) -> None:
        self.dim = dim
        self.max_elements = max_elements
        self.ef_construction = ef_construction
        self.M = M
        self.ef_search = ef_search

        self._lock = threading.RLock()
        self._index = hnswlib.Index(space="cosine", dim=dim)
        self._index.init_index(
            max_elements=max_elements,
            ef_construction=ef_construction,
            M=M,
            allow_replace_deleted=True,
        )
        self._index.set_ef(ef_search)

        self._doc_to_label: dict[str, int] = {}
        self._label_to_doc: dict[int, str] = {}
        self._vectors: dict[int, np.ndarray] = {}
        self._next_label: int = 0

    @property
    def size(self) -> int:
        with self._lock:
            return len(self._doc_to_label)

    def upsert(self, doc_id: str, embedding: list[float] | np.ndarray) -> None:
        vec = np.asarray(embedding, dtype=np.float32)
        if vec.shape != (self.dim,):
            return
        norm = float(np.linalg.norm(vec))
        if norm > 1e-8:
            vec = vec / norm

        with self._lock:
            if len(self._doc_to_label) + 1 >= self.max_elements:
                self.max_elements *= 2
                self._index.resize_index(self.max_elements)

            old_label = self._doc_to_label.get(doc_id)
            if old_label is not None:
                try:
                    self._index.mark_deleted(old_label)
                except RuntimeError:
                    pass
                self._vectors.pop(old_label, None)
                self._label_to_doc.pop(old_label, None)

            label = self._next_label
            self._next_label += 1
            self._index.add_items(vec.reshape(1, -1), np.array([label], dtype=np.int64))
            self._doc_to_label[doc_id] = label
            self._label_to_doc[label] = doc_id
            self._vectors[label] = vec

    def bulk_load(self, items: list[tuple[str, list[float]]]) -> int:
        if not items:
            return 0
        with self._lock:
            needed = len(self._doc_to_label) + len(items) + 1024
            if needed >= self.max_elements:
                while self.max_elements < needed:
                    self.max_elements *= 2
                self._index.resize_index(self.max_elements)

            vecs = []
            labels = []
            for doc_id, emb in items:
                vec = np.asarray(emb, dtype=np.float32)
                if vec.shape != (self.dim,):
                    continue
                norm = float(np.linalg.norm(vec))
                if norm > 1e-8:
                    vec = vec / norm
                if doc_id in self._doc_to_label:
                    old_label = self._doc_to_label[doc_id]
                    try:
                        self._index.mark_deleted(old_label)
                    except RuntimeError:
                        pass
                    self._vectors.pop(old_label, None)
                    self._label_to_doc.pop(old_label, None)
                label = self._next_label
                self._next_label += 1
                self._doc_to_label[doc_id] = label
                self._label_to_doc[label] = doc_id
                self._vectors[label] = vec
                vecs.append(vec)
                labels.append(label)

            if vecs:
                mat = np.vstack(vecs)
                lbl = np.asarray(labels, dtype=np.int64)
                self._index.add_items(mat, lbl)
            return len(vecs)

    def delete(self, doc_id: str) -> None:
        with self._lock:
            label = self._doc_to_label.pop(doc_id, None)
            if label is None:
                return
            self._label_to_doc.pop(label, None)
            self._vectors.pop(label, None)
            try:
                self._index.mark_deleted(label)
            except RuntimeError:
                pass

    def search(self, query_embedding: list[float] | np.ndarray, k: int = 20) -> list[tuple[str, float]]:
        """Return up to `k` `(doc_id, cosine_similarity)` pairs sorted descending."""
        q = np.asarray(query_embedding, dtype=np.float32)
        norm = float(np.linalg.norm(q))
        if norm > 1e-8:
            q = q / norm

        with self._lock:
            n = len(self._doc_to_label)
            if n == 0:
                return []
            actual_k = min(k, n)
            if self.ef_search < actual_k:
                self._index.set_ef(actual_k)
            labels, distances = self._index.knn_query(q.reshape(1, -1), k=actual_k)
            results: list[tuple[str, float]] = []
            for lbl, dist in zip(labels[0], distances[0]):
                doc_id = self._label_to_doc.get(int(lbl))
                if doc_id is not None:
                    # hnswlib cosine distance = 1 - cosine_similarity
                    results.append((doc_id, float(1.0 - dist)))
            return results

    def exact_search(self, query_embedding: list[float] | np.ndarray, k: int = 20) -> list[tuple[str, float]]:
        """Exact brute-force cosine similarity search for Recall@k ground truth."""
        q = np.asarray(query_embedding, dtype=np.float32)
        norm = float(np.linalg.norm(q))
        if norm > 1e-8:
            q = q / norm

        with self._lock:
            if not self._vectors:
                return []
            labels = list(self._vectors.keys())
            mat = np.vstack([self._vectors[lbl] for lbl in labels])
            sims = mat @ q
            actual_k = min(k, len(labels))
            top_idx = np.argpartition(-sims, actual_k - 1)[:actual_k]
            top_idx = top_idx[np.argsort(-sims[top_idx])]
            return [(self._label_to_doc[labels[i]], float(sims[i])) for i in top_idx]
