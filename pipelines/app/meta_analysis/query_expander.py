from typing import List, Union
from meta_analysis.models import SearchTerm, Operator
from helpers.elastic_utils import get_es_client
from helpers.logs import logger
from helpers.settings import settings
from meta_analysis.models import MetaAnalysisExpandRequest
import re

class InvalidSyntaxException(Exception):
    pass

class QueryExpander:
    def __init__(self, request: MetaAnalysisExpandRequest):

        if not self.validate_raw_query(request.raw_query_string):
            raise InvalidSyntaxException(
                """Invalid raw query string syntax.
                1. Use AND, OR, and NOT to combine terms.
                2. Group terms with parentheses when using multiple operators.
                3. Wrap multi-word terms in double quotes.

                Example: diabetes AND ("heart disease" OR "heart failure")"""
            )
        parsed = self.parse_raw_query_to_search_terms(request.raw_query_string)

        self.request = MetaAnalysisExpandRequest.parse_obj({
            **request.dict(exclude={"search_terms"}),
            "search_terms": parsed["search_terms"]
        })

        self.search_terms = self.request.search_terms
        self.client = get_es_client()

    def _singularize(self, word):
        if word.endswith("ies"):
            return word[:-3] + "y"
        elif word.endswith("es"):
            return word[:-2]
        elif word.endswith("s") and not word.endswith("ss"):
            return word[:-1]
        return word

    def expand_query(self):
        expanded_terms = self._expand_search_terms(self.search_terms)
        return self._convert_to_query_string(expanded_terms)

    def _expand_search_terms(self, terms: List[SearchTerm]):
        try:
            return [self._expand_single_term(term) for term in terms]
        except Exception as e:
            logger.error(f"Error expanding search terms: {str(e)}")
            return terms  # fallback to original terms

    def _expand_single_term(self, search_term: SearchTerm):
        expanded_terms = []

        for term in search_term.terms:
            if isinstance(term, SearchTerm):
                expanded_terms.append(self._expand_single_term(term))
            elif isinstance(term, str):
                related_terms = self._get_related_terms(term)
                singular_term = self._singularize(term)
                if singular_term != term:
                    related_terms.update(self._get_related_terms(singular_term))

                # wrap related terms within OR 
                or_group = SearchTerm(operator=Operator._or, terms=list(related_terms))
                expanded_terms.append(or_group)

        return SearchTerm(operator=search_term.operator, terms=expanded_terms)

    def _get_related_terms(self, term: str):
        related_terms = {term}
        try:
            response = self.client.search(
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
        except Exception as e:
            logger.warning(f"Elastic query failed for term '{term}': {str(e)}")
        return set(filter(None, related_terms))  # remove any empty strings

    def _convert_to_query_string(self, search_terms: List[SearchTerm]):
        """Convert fully expanded search terms into a query string, preserving original boolean structure."""
        return self._build_query_from_terms(search_terms)

    def _build_query_from_terms(
        self,
        terms: List[Union[str, SearchTerm]],
        parent_operator: Operator = Operator._or,
    ):
        query_parts = []

        for term in terms:
            if isinstance(term, SearchTerm):
                nested = self._build_query_from_terms(
                    term.terms, parent_operator=term.operator
                )
                query_parts.append(f"({nested})")
            else:
                query_parts.append('"' + term.replace('"', "") + '"')

        join_op = f" {parent_operator.value.upper()} "
        return join_op.join(query_parts)

    def parse_raw_query_to_search_terms(self, raw_query: str):

        def tokenize(query: str):
            query = re.sub(r'([()])', r' \1 ', query)
            return re.findall(r'"[^"]+"|\(|\)|\bAND\b|\bOR\b|\bNOT\b|[^\s()]+', query, re.IGNORECASE)

        def parse_expression(index: int):
            terms = []
            current_operator = None

            while index < len(tokens):
                token = tokens[index].strip('"')
                upper = token.upper()

                if upper == 'NOT':
                    index += 1
                    if tokens[index] == '(':
                        expr, index = parse_expression(index + 1)
                    else:
                        expr = tokens[index].strip('"')
                        index += 1
                    terms.append({
                        "operator": "not",
                        "terms": [expr]
                    })
                    continue

                elif token == '(':
                    expr, index = parse_expression(index + 1)
                    terms.append(expr)

                elif token == ')':
                    break

                elif upper in {"AND", "OR"}:
                    current_operator = upper.lower()

                else:
                    terms.append(token)

                index += 1

            normalized_terms = []
            for t in terms:
                if isinstance(t, dict) and t.get("operator") in {"and", "or"} and len(t["terms"]) == 1:
                    normalized_terms.append(t["terms"][0])
                else:
                    normalized_terms.append(t)

            if current_operator:
                return {"operator": current_operator, "terms": normalized_terms}, index
            elif len(normalized_terms) == 1:
                return normalized_terms[0], index
            else:
                return {"operator": "or", "terms": normalized_terms}, index

        tokens = tokenize(raw_query)
        parsed_structure, _ = parse_expression(0)

        logger.info(f"parsed structure for raw query: {parsed_structure}")

        return {"search_terms": [parsed_structure]}


    def validate_raw_query(self, raw_query: str):

        def parentheses_balanced(query: str):
            count = 0
            for char in query:
                if char == '(':
                    count += 1
                elif char == ')':
                    count -= 1
                if count < 0:
                    return False
            return count == 0

        def tokenize(query: str):
            pattern = r'"[^"]+"|\(|\)|\bAND\b|\bOR\b|\bNOT\b|[^\s()]+'
            return [t.strip() for t in re.findall(pattern, query, re.IGNORECASE) if t.strip()]

        def is_token_sequence_valid(tokens: list):
            if not tokens:
                return False

            last_token = None
            for token in tokens:
                upper = token.upper()

                if upper in {"AND", "OR"}:
                    if last_token is None or last_token.upper() in {"AND", "OR", "NOT", "("}:
                        return False
                elif upper == "NOT":
                    if last_token is not None and last_token.upper() not in {"AND", "OR", "NOT", "("}:
                        return False
                elif token == ")":
                    if last_token in {"AND", "OR", "NOT", "("}:
                        return False
                last_token = token

            if last_token and last_token.upper() in {"AND", "OR", "NOT"}:
                return False

            return True

        if not parentheses_balanced(raw_query):
            return False

        tokens = tokenize(raw_query)
        return is_token_sequence_valid(tokens)
