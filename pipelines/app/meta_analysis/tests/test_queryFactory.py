import sys
import os

current_path = os.path.dirname(os.path.abspath(__file__))
parent_path = os.path.abspath(os.path.join(current_path, "../../"))
if parent_path not in sys.path:
    sys.path.insert(0, parent_path)

from meta_analysis.models import MetaAnalysisRequest, Operator, SearchField
from meta_analysis.query_factory import QueryFactory, InvalidUsageException
import pytest
from unittest.mock import MagicMock, patch
from collections import namedtuple


@pytest.fixture
def sample_input():
    def factory(**overrides):
        base = {
            "kbs": [],
            "page_size": None,
            "page_number": 1,
            "search_terms": [
                {"terms": ["testing_basic", "test1"], "operator": Operator._and},
                {"terms": ["test2"], "operator": Operator._and},
                {"terms": ["not_test"], "operator": Operator._not}
            ],
            "search_fields": [SearchField.text, SearchField.title, SearchField.journal, SearchField.affiliation]
        }
        base.update(overrides)
        return MetaAnalysisRequest(**base)
    return factory


@pytest.fixture
def query_factory(sample_input):
    return QueryFactory(sample_input())


def test_get_sort_param(query_factory):
    test_field = namedtuple("testField", ["field"])
    test_sorting = namedtuple("testSort", ["field", "asc"])

    sort_obj1 = test_sorting(test_field("year"), True)
    sort_obj2 = test_sorting(test_field("title"), False)

    res = query_factory.get_sort_param([sort_obj1, sort_obj2])

    expected_output = [{"year": {"order": "asc"}}, {"title": {"order": "desc"}}]

    assert res == expected_output


def test_create_and_or_query_basic(sample_input):
    qf = QueryFactory(sample_input())
    expected_output = '("testing_basic" OR "test1") AND ("test2") NOT ("not_test")'

    print(qf.prepared_search_terms)

    assert qf.prepared_search_terms == expected_output


def test_create_and_or_query_fuzzy(sample_input):
    fuzzy_input = sample_input(search_terms=[{"terms": ["test~1"], "operator": Operator._and}])
    qf = QueryFactory(fuzzy_input)

    expected_output = '("test~1")'

    assert qf.prepared_search_terms == expected_output


def test_create_and_or_query_invalid_fuzzy(sample_input):
    invalid_fuzzy_input = sample_input(search_terms=[{"terms": ["test~3"], "operator": Operator._and}])

    with pytest.raises(InvalidUsageException):
        QueryFactory(invalid_fuzzy_input)

def test_create_and_or_query_wildcard(sample_input):
    wildcard_input = sample_input(search_terms=[{"terms": ["test*"], "operator": Operator._and}])
    qf = QueryFactory(wildcard_input)

    expected_output = '("test*")'

    assert qf.prepared_search_terms == expected_output


def test_create_and_or_query_invalid_wildcard(sample_input):
    invalid_wildcard_input = sample_input(search_terms=[{"terms": ["te*"], "operator": Operator._and}])

    with pytest.raises(InvalidUsageException):
        QueryFactory(invalid_wildcard_input)


def test_create_and_or_query_specific(sample_input):
    specific_input1 = sample_input(search_terms=[{"terms": ["test[tiab]"], "operator": Operator._and}])
    specific_input2 = sample_input(search_terms=[{"terms": ["test[ti]"], "operator": Operator._and}])
    specific_input3 = sample_input(search_terms=[{"terms": ["test[ab]"], "operator": Operator._and}])
    
    qf1 = QueryFactory(specific_input1)
    qf2 = QueryFactory(specific_input2)
    qf3 = QueryFactory(specific_input3)

    expected_output1 = '("(text:test OR title:test)")'
    expected_output2 = '("(title:test)")'
    expected_output3 = '("(text:test)")'

    assert qf1.prepared_search_terms == expected_output1
    assert qf2.prepared_search_terms == expected_output2
    assert qf3.prepared_search_terms == expected_output3


def test_string_match_query(query_factory):
    query_factory._QueryFactory__string_match_query()
    query = query_factory._search_terms_query

    assert len(query) > 0
    assert "query_string" in query[0]
    assert "fields" in query[0]["query_string"]
    assert "query" in query[0]["query_string"]

def test_ranges_query(sample_input):
    # query_factory._QueryFactory__ranges_query()
    # range_query = query_factory._ranges_query
    range_query_sample = sample_input(year_from=202,
                                      year_to=2024,
                                      h_index_from=1,
                                      h_index_to=20,
                                      is_public_article=True)

    qf = QueryFactory(range_query_sample)
    ranges = qf._ranges_query
    
    assert any("year" in item.get("range", {}) for item in ranges)
    assert any("journal_ranking.h_index" in item.get("range", {}) for item in ranges)
    assert any("is_public_article" in item.get("match", {}) for item in ranges)


def test_sections_query(query_factory):
    section_query = query_factory._sections_query

    assert section_query == [{"match": {"section_type": "ABSTRACT"}}]


def test_search_terms_query(query_factory):
    qf = query_factory
    qf._search_terms_query = [{"terms": "search_term"}]
    qf._sections_query = [{"section": "section_query"}]
    qf._ranges_query = [{"range": "range_query"}]

    expected_queries = [{"terms": "search_term"}, {"section": "section_query"}, {"range": "range_query"}]

    assert qf.search_terms_query == {"bool": {"must": expected_queries}}


@patch("meta_analysis.query_factory.get_es_client", new_callable=MagicMock)
def test_expand_seach_terms(mock_es_client, sample_input):

    test_res = {
        "hits":{
            "hits": [
                {
                    "_source": {
                        "name": "testing_name",
                        "synonyms": ["test1", "test2"]
                    }
                }
            ]
        }
    }

    mock_client = MagicMock()
    mock_client.search.return_value = test_res
    mock_es_client.return_value = mock_client

    expand_search_input = sample_input(search_terms=[{"terms": ["testing"], "operator": Operator._and}])
    qf = QueryFactory(expand_search_input)

    qf.expand_search_terms()

    # assuming there is one search term for testing purpose
    expanded_terms = qf.search_terms[0].terms
    assert "testing" in expanded_terms
    assert "testing_name" in expanded_terms
    assert "test1" in expanded_terms
    assert "test2" in expanded_terms


@patch("meta_analysis.query_factory.get_es_client", new_callable=MagicMock)
def test_expand_search_terms_exception(mock_es_client, sample_input):

    mock_client = MagicMock()
    mock_client.search.side_effect = Exception("Error")
    mock_es_client.return_value = mock_client

    expand_search_input = sample_input(search_terms=[{"terms": ["testing"], "operator": Operator._and}])
    qf = QueryFactory(expand_search_input)

    original_terms = qf.search_terms.copy()
    qf.expand_search_terms()

    assert qf.search_terms == original_terms

