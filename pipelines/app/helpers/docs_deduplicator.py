import inspect
import re
from typing import Dict, List

import numpy as np
import pandas as pd
from datasketch import MinHash, MinHashLSH


class DocumentDeduplicator:
    def __init__(self, docs: List[Dict], text_field="text", id_field="id"):
        self.docs = docs
        self.text_field = text_field
        self.id_field = id_field

    @staticmethod
    def clean_text(text):
        # remove extra whitespaces and transform to lowercase
        text = re.sub("\s+", " ", text).lower()
        # remove special characters
        return re.sub(r"[^a-zA-Z0-9\s]", "", text)

    def get_shingles(self, text: str, k: int):
        text = self.clean_text(text)
        shingles = set()
        words = text.split(" ")
        for i in range(0, len(words) - k + 1):
            shingles.add(" ".join(words[i : i + k]))
        return shingles

    @staticmethod
    def get_cosine_similarity(embedding_a, embedding_b):
        dot_product = np.dot(embedding_a, embedding_b)
        magnitude_A = np.linalg.norm(embedding_a)
        magnitude_B = np.linalg.norm(embedding_b)
        return dot_product / (magnitude_A * magnitude_B)

    def deduplicate_minHash_LSH(self, threshold=0.8, k=5, num_perm=200):
        lsh = MinHashLSH(threshold=threshold, num_perm=num_perm)
        minHash_map = {}

        for doc in self.docs:
            shingles = self.get_shingles(doc[self.text_field], k)
            mh = MinHash(num_perm=num_perm)
            for sh in shingles:
                mh.update(sh.encode("utf8"))
            minHash_map[doc[self.id_field]] = mh
            lsh.insert(doc[self.id_field], mh)

        return self._filter_duplicates(minHash_map, lsh.query)

    def deduplicate_cosine_similarity(self, threshold=0.9):
        rows = []
        cosine_similarity_map_of_pairs = {}

        for doc_a in self.docs:
            for doc_b in self.docs:
                pair_key = str(set([doc_a[self.id_field], doc_b[self.id_field]]))
                if pair_key in cosine_similarity_map_of_pairs:
                    cosine_similarity = cosine_similarity_map_of_pairs[pair_key]
                else:
                    cosine_similarity = self.get_cosine_similarity(
                        doc_a["embedding"], doc_b["embedding"]
                    )
                    cosine_similarity_map_of_pairs[pair_key] = cosine_similarity
                rows.append(
                    [doc_a[self.id_field], doc_b[self.id_field], cosine_similarity]
                )

        df = pd.DataFrame(rows, columns=["A", "B", "CosineSimilarity"])
        groups = df[df["CosineSimilarity"] > threshold].groupby(by="A")

        return self._filter_duplicates(groups.get_group)

    def _filter_duplicates(self, mapping, query_func=None):
        def get_dups(doc):
            if inspect.ismethod(mapping):
                return set(mapping(doc[self.id_field])["B"])
            return set(query_func(mapping[doc[self.id_field]]))

        # get the duplicates of each document
        dup_groups = []
        for doc in self.docs:
            dup_groups.append(get_dups(doc))

        # merge the group with common documents
        dup_groups_merged = []
        while len(dup_groups) > 0:
            current_group = dup_groups.pop(0)
            for dup_group in dup_groups.copy():
                if current_group.intersection(dup_group):
                    current_group.update(dup_group)
                    dup_groups.remove(dup_group)
            dup_groups_merged.append(current_group)

        # get the document with highest score from each merged_group
        de_duped_docs = []
        dup_groups = []  # TODO: Only for testing
        for dup_group in dup_groups_merged:
            dups_docs = [doc for doc in self.docs if doc[self.id_field] in dup_group]
            unique_doc = max(dups_docs, key=lambda doc: doc["score"])
            de_duped_docs.append(unique_doc)
            # TODO: Only for testing
            dup_groups.append(
                {"choosed_item_id": unique_doc[self.id_field], "docs": dups_docs}
            )

        return de_duped_docs, dup_groups
