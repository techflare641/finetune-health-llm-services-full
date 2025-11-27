from helpers.logs import logger
from meta_analysis.models import MetaAnalysisRequest, Operator, SearchTerm
from helpers.elastic_utils import get_es_client
from helpers.settings import settings
from helpers.utils import chunked_iterable
import inflect
from search.utils import update_kbs_to_parents, create_kb_filters_query

ANALYSIS_SECTIONS = "ABSTRACT"
MAX_BATCH_SIZE = 500

class InvalidUsageException(Exception):
    pass

class QueryFactory:

    inflect_engine = inflect.engine()

    def __init__(self, request: MetaAnalysisRequest):
        logger.debug(f"Build query for search terms: {request.search_terms}")

        self.kbs = request.kbs
        self.kb_parent_map = None
        self.kbs, self.kb_parent_map = update_kbs_to_parents(self.kbs, include_abstract_missing=True)
        self.article_identifiers = request.article_identifiers
        self.search_terms = request.search_terms
        self.query_expansion = request.query_expansion
        if self.query_expansion:
            self.expand_search_terms()
        self.search_fields = [f.field for f in request.search_fields]
        self.sort = self.get_sort_param(request.sort)
        self.page_size = request.page_size
        self.page_number = request.page_number
        self.year_from = request.year_from
        self.year_to = request.year_to
        self.impact_factor_from = request.impact_factor_from
        self.impact_factor_to = request.impact_factor_to
        self.h_idnex_from = request.h_idnex_from
        self.h_index_to = request.h_index_to
        self.is_public_article = request.is_public_article
        self.publication_type = request.publication_type
        self.case_sensitive = request.case_sensitive
        self._search_terms_query = None
        self._ranges_query = None 
        self._kbs_filters_query = create_kb_filters_query(self.kbs, self.kb_parent_map)
        self.__create_and_or_query()
        self.__string_match_query()
        self.__ranges_query()
        self.__sections_query()
        self._article_ids_query = None
        self.__create_article_ids_query()
        self.__create_final_query()
        
    def __create_article_ids_query(self):

        if not self.article_identifiers:
            self._article_ids_query = []
            return

        self._article_ids_query = []

        for batch_index, batch in enumerate(
            chunked_iterable(self.article_identifiers, MAX_BATCH_SIZE)
        ):
            logger.debug(
                f"Processing batch {batch_index + 1} with {len(batch)} article identifiers"
            )

            should_queries = []

            for identifier in batch:
                logger.debug(
                    f"Processing identifier - Type: {identifier.article_id_type}, ID: {identifier.article_id}"
                )

                should_queries.append(
                    {
                        "bool": {
                            "must": [
                                {
                                    "bool": {
                                        "must": [
                                            {
                                                "term": {
                                                    "source_links.idtype.keyword": identifier.article_id_type
                                                }
                                            },
                                            {
                                                "term": {
                                                    "source_links.value.keyword": identifier.article_id
                                                }
                                            },
                                        ]
                                    }
                                }
                            ]
                        }
                    }
                )

                should_queries.append(
                    {
                        "bool": {
                            "must": [
                                {
                                    "bool": {
                                        "must": [
                                            {
                                                "term": {
                                                    "alternative_article_ids.idtype.keyword": identifier.article_id_type
                                                }
                                            },
                                            {
                                                "term": {
                                                    "alternative_article_ids.value.keyword": identifier.article_id
                                                }
                                            },
                                        ]
                                    }
                                }
                            ]
                        }
                    }
                )

            self._article_ids_query.append({"bool": {"should": should_queries}})
            logger.debug(f"Finished processing batch {batch_index + 1}")

    def get_sort_param(self, sort):
        params = []
        for s in sort:
            params.append({s.field.field: {"order": "asc" if s.asc else "desc"}})
        return params

    def __create_and_or_query(self):
        if self.search_terms is None:
            self.prepared_search_terms = ""
            return
        search_term_query = ""
        for index, search in enumerate(self.search_terms):
            operator = (
                search.operator.value.upper()
                if index > 0 or search.operator == Operator._not
                else ""
            )
            terms = search.terms

            processed_terms = []
            for term in terms:
                if isinstance(term, SearchTerm):
                    # Send to helper function to process nested SearchTerm
                    nested_query = self._process_nested_search_term(term)
                    processed_terms.append(f"({nested_query})")
                else:
                    field_specific = None
                    if "]" in term:
                        term_parts = term.split("[")
                        if len(term_parts) == 2 and term_parts[1].endswith("]"):
                            term = term_parts[0].strip()
                            tag = term_parts[1][:-1]
                            if tag == "tiab":
                                field_specific = ["text", "title"]
                            if tag == "ti":
                                field_specific = ["title"]
                            elif tag == "ab":
                                field_specific = ["text"]

                            logger.debug(f"field_specific: {field_specific}")
                            logger.debug(f"tag given --> {tag}")
                    if term.startswith('"') and term.endswith('"'):
                        if field_specific:
                            field_queries = [
                                f'{field}:"{term}"' for field in field_specific
                            ]
                            processed_terms.append(f"({' OR '.join(field_queries)})")
                        else:
                            processed_terms.append(f'"{term}"')
                    # Handle proximity or fuzzy searches
                    elif "~" in term:
                        if "~3" in term:
                            error_message = f"Invalid edit distance in term '{term}' - valid distances are 0, 1, or 2"
                            logger.warning(error_message)
                            raise InvalidUsageException(error_message)
                        if field_specific:
                            field_queries = [
                                f'{field}:"{term}"' for field in field_specific
                            ]
                            processed_terms.append(f"({' OR '.join(field_queries)})")
                        else:
                            processed_terms.append(term)
                    elif "*" in term or "?" in term:
                        first_wildcard = (
                            min(term.find("*"), term.find("?"))
                            if "?" in term
                            else term.find("*")
                        )
                        if first_wildcard >= 3 or first_wildcard == -1:
                            if field_specific:
                                field_queries = [
                                    f'{field}:"{term}"' for field in field_specific
                                ]
                                processed_terms.append(
                                    f"({' OR '.join(field_queries)})"
                                )
                            else:
                                processed_terms.append(term)
                        else:
                            error_message = f"Invalid wildcard term '{term}' skipped - needs 3 characters before wildcard"
                            logger.warning(error_message)
                            raise InvalidUsageException(error_message)
                    else:
                        if field_specific:
                            field_queries = [
                                f'{field}:"{term}"' for field in field_specific
                            ]
                            processed_terms.append(f"({' OR '.join(field_queries)})")
                        else:
                            processed_terms.append(term)

            join_operator = "OR"
            query = f" {join_operator} ".join(
                [f'"{term}"' for term in [t.replace('"', "") for t in processed_terms]]
            )
            search_term_query += f" {operator} ({query})"
        search_term_query = search_term_query.strip()

        logger.debug(f"AND/OR separated search terms: {search_term_query}")
        self.prepared_search_terms = search_term_query

    def _process_nested_search_term(self, search_term):
        """Helper function to process nested SearchTerm objects."""
        processed_terms = []
        for term in search_term.terms:
            if isinstance(term, SearchTerm):
                # Recursively process nested SearchTerm instances
                nested_query = self._process_nested_search_term(term)
                processed_terms.append(f"({nested_query})")
            else:
                processed_terms.append(term)
        return f" {search_term.operator.value.upper()} ".join(processed_terms)

    def __string_match_query(self):
        queries = []

        # Only add query_string if we have search terms
        if self.prepared_search_terms:
            queries.append(
                {
                    "query_string": {
                        "fields": self.search_fields,
                        "query": self.prepared_search_terms,
                        "allow_leading_wildcard": False,
                        "analyze_wildcard": False,
                        "auto_generate_synonyms_phrase_query": False,
                        "fuzziness": "AUTO",
                        "phrase_slop": 2,
                        "default_operator": "AND",
                        "quote_analyzer": "standard",
                        "analyzer": "keyword" if self.case_sensitive else "standard",
                    }
                }
            )

        if self.publication_type:
            queries.append(
                {
                    "terms": {
                        "article_types": self.publication_type,
                    }
                }
            )

        self._search_terms_query = queries

    def __build_range(self, key, from_value, to_value, format=None):
        if not from_value and not to_value:
            return None
        if from_value == to_value:
            return {"match": {key: str(from_value) if format else from_value}}
        range = {}
        if format:
            range["format"] = format
        if from_value:
            range["gte"] = from_value
        if to_value:
            range["lte"] = to_value
        return {"range": {key: range}}

    def __is_public_article(self):
        if not self.is_public_article:
            return None
        return {"match": {"is_public_article": self.is_public_article}}

    def __ranges_query(self):
        ranges = [
            self.__build_range("year", self.year_from, self.year_to, format="yyyy"),
            self.__build_range(
                "journal_info.sjr", self.impact_factor_from, self.impact_factor_to
            ),
            self.__build_range(
                "journal_info.h_index", self.h_idnex_from, self.h_index_to
            ),
            self.__is_public_article(),
        ]
        self._ranges_query = list(filter(None, ranges))

    def __sections_query(self):
        queries = [{"match": {"section_type": ANALYSIS_SECTIONS}}]
        self._sections_query = queries

    def __create_final_query(self):
        queries = []

        queries.extend(
            self._article_ids_query
            if self._article_ids_query
            else self._search_terms_query or []
        )
        for query in [self._ranges_query]:
            if query:
                queries.extend(query)
        queries.append(self._kbs_filters_query)
        

        self._final_query = {"bool": {"must": queries}}
        logger.debug(f"search_queries: {self._final_query}")

    @property
    def search_terms_query(self):
        return self._final_query
    
    def _singularize(self, word):
        if word.endswith("ies"):
            return word[:-3] + "y"
        elif word.endswith("es"):
            return word[:-2]
        elif word.endswith("s") and not word.endswith("ss"):
            return word[:-1]
        return word

    def expand_search_terms(self):
        try:
            client = get_es_client()
            new_search_terms = []

            for search_term in self.search_terms:
                related_terms = set()
                terms = search_term.terms
                terms += [self._singularize(t) for t in terms]
                for term in terms:
                    related_terms.add(term)
                    # Search for both descriptor_name and qualifier_name
                    response = client.search(
                        index=settings.pubmed_mesh_index_name,
                        size=3,
                        query={
                            "bool": {
                                "should": [
                                    {
                                        "match": {
                                            "descriptor_name": {
                                                "query": term,
                                                "boost": 4.0,
                                            }
                                        }
                                    },
                                    {
                                        "match": {
                                            "concepts.concept_name": {
                                                "query": term,
                                                "boost": 2.0,
                                            }
                                        }
                                    },
                                    {
                                        "match": {
                                            "concepts.terms.term_string": {
                                                "query": term,
                                                "boost": 1.0,
                                            }
                                        }
                                    },
                                ],
                                "minimum_should_match": 1,
                            }
                        },
                    )
                    for hit in response["hits"]["hits"]:
                        related_terms.add(hit["_source"]["descriptor_name"])

                        # Add concept names
                        if "concepts" in hit["_source"]:
                            for concept in hit["_source"]["concepts"]:
                                if "concept_name" in concept:
                                    related_terms.add(concept["concept_name"])
                                if "terms" in concept:
                                    for concept_term in concept["terms"]:
                                        related_terms.add(concept_term["term_string"])

                        # Add related descriptors
                        if "see_related" in hit["_source"]:
                            for related in hit["_source"]["see_related"]:
                                related_terms.add(related["name"])

                        # Add entry combinations (output descriptors)
                        if "entry_combinations" in hit["_source"]:
                            for entry in hit["_source"]["entry_combinations"]:
                                if "output_descriptor" in entry:
                                    related_terms.add(
                                        entry["output_descriptor"]["name"]
                                    )
                new_search_terms.append(
                    SearchTerm(operator=search_term.operator, terms=list(related_terms))
                )
            self.search_terms = new_search_terms
        except Exception as e:
            logger.error(f"Error expanding search terms: {str(e)}")
            # Fall back to original terms
