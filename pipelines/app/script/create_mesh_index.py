import time

from elasticsearch import NotFoundError, helpers
from helpers.elastic_utils import get_es_client
from helpers.logs import logger
from helpers.settings import settings
from lxml import etree


def create_mesh_index_mapping(es, index_name):
    exists = es.indices.exists(index=index_name)
    logger.info(f"Mesh terms Index exists: {exists}")

    if exists:
        try:
            count = es.count(index=index_name)["count"]
            logger.info(f"Mesh terms Document count: {count}")
            if count > 0:
                logger.info(
                    "Mesh terms Index already exists and contains data, exiting."
                )
                return False
        except NotFoundError:
            logger.info(
                "Mesh terms Index appears to exist but is not accessible, recreating..."
            )
            es.indices.delete(index=index_name)
    else:
        logger.info(f"Creating index {index_name}...")
        es.indices.create(
            index=index_name,
            body={
                "settings": {
                    "number_of_replicas": 0,
                    "number_of_shards": 1,
                    "refresh_interval": -1,
                },
                "mappings": {
                    "properties": {
                        "descriptor_ui": {"type": "keyword"},
                        "descriptor_name": {"type": "text"},
                        "date_created": {"type": "date"},
                        "date_revised": {"type": "date"},
                        "date_established": {"type": "date"},
                        "allowable_qualifiers": {
                            "type": "nested",
                            "properties": {
                                "ui": {"type": "keyword"},
                                "name": {"type": "text"},
                                "abbreviation": {"type": "keyword"},
                            },
                        },
                        "history_note": {"type": "text"},
                        "online_note": {"type": "text"},
                        "public_mesh_note": {"type": "text"},
                        "annotation": {"type": "text"},
                        "previous_indexing": {"type": "text"},
                        "pharmacological_actions": {
                            "type": "nested",
                            "properties": {
                                "ui": {"type": "keyword"},
                                "name": {"type": "text"},
                            },
                        },
                        "tree_numbers": {"type": "keyword"},
                        "entry_combinations": {
                            "type": "nested",
                            "properties": {
                                "input_descriptor": {
                                    "type": "nested",
                                    "properties": {
                                        "ui": {"type": "keyword"},
                                        "name": {"type": "text"},
                                    },
                                },
                                "input_qualifier": {
                                    "type": "nested",
                                    "properties": {
                                        "ui": {"type": "keyword"},
                                        "name": {"type": "text"},
                                    },
                                },
                                "output_descriptor": {
                                    "type": "nested",
                                    "properties": {
                                        "ui": {"type": "keyword"},
                                        "name": {"type": "text"},
                                    },
                                },
                            },
                        },
                        "see_related": {
                            "type": "nested",
                            "properties": {
                                "ui": {"type": "keyword"},
                                "name": {"type": "text"},
                            },
                        },
                        "concepts": {
                            "type": "nested",
                            "properties": {
                                "concept_ui": {"type": "keyword"},
                                "concept_name": {"type": "text"},
                                "registry_numbers": {"type": "keyword"},
                                "scope_note": {"type": "text"},
                                "related_registry_numbers": {"type": "keyword"},
                                "concept_relations": {
                                    "type": "nested",
                                    "properties": {
                                        "relation_name": {"type": "keyword"},
                                        "concept1_ui": {"type": "keyword"},
                                        "concept2_ui": {"type": "keyword"},
                                    },
                                },
                                "terms": {
                                    "type": "nested",
                                    "properties": {
                                        "term_ui": {"type": "keyword"},
                                        "term_string": {"type": "text"},
                                        "date_created": {"type": "date"},
                                        "thesaurus_ids": {"type": "keyword"},
                                    },
                                },
                            },
                        },
                    }
                },
            },
        )
        return True


def extract_date(element):
    """Extracts and formats date from XML element"""
    if element is not None:
        year = element.findtext("Year")
        month = element.findtext("Month", "01")  # Default to January if missing
        day = element.findtext("Day", "01")  # Default to 1st if missing
        return f"{year}-{month.zfill(2)}-{day.zfill(2)}" if year else None
    return None


def parse_mesh_xml(es, index_name, file_path):
    """Parses XML file and extracts all necessary fields"""
    records = []
    tree = etree.parse(file_path)
    root = tree.getroot()

    for record in root.findall("DescriptorRecord"):
        descriptor_ui = record.findtext("DescriptorUI")
        descriptor_name = record.findtext("DescriptorName/String")

        # Dates
        date_created = extract_date(record.find("DateCreated"))
        date_revised = extract_date(record.find("DateRevised"))
        date_established = extract_date(record.find("DateEstablished"))

        # Allowable Qualifiers
        qualifiers = []
        for qual in record.findall(".//AllowableQualifier"):
            qualifiers.append(
                {
                    "ui": qual.findtext("QualifierReferredTo/QualifierUI"),
                    "name": qual.findtext("QualifierReferredTo/QualifierName/String"),
                    "abbreviation": qual.findtext("Abbreviation"),
                }
            )

        # Notes & Annotation
        history_note = record.findtext("HistoryNote")
        online_note = record.findtext("OnlineNote")
        public_mesh_note = record.findtext("PublicMeSHNote")
        annotation = record.findtext("Annotation")

        # Previous Indexing
        previous_indexing = [pi.text for pi in record.findall(".//PreviousIndexing")]

        # Pharmacological Actions
        pharmacological_actions = []
        for action in record.findall(".//PharmacologicalAction"):
            pharmacological_actions.append(
                {
                    "ui": action.findtext("DescriptorReferredTo/DescriptorUI"),
                    "name": action.findtext(
                        "DescriptorReferredTo/DescriptorName/String"
                    ),
                }
            )

        # Tree Numbers
        tree_numbers = [tn.text for tn in record.findall(".//TreeNumber")]

        # Entry Combination List
        entry_combinations = []
        for entry in record.findall(".//EntryCombination"):
            in_descriptor_ui = entry.findtext("ECIN/DescriptorReferredTo/DescriptorUI")
            in_descriptor_name = entry.findtext(
                "ECIN/DescriptorReferredTo/DescriptorName/String"
            )
            in_qualifier_ui = entry.findtext("ECIN/QualifierReferredTo/QualifierUI")
            in_qualifier_name = entry.findtext(
                "ECIN/QualifierReferredTo/QualifierName/String"
            )

            out_descriptor_ui = entry.findtext(
                "ECOUT/DescriptorReferredTo/DescriptorUI"
            )
            out_descriptor_name = entry.findtext(
                "ECOUT/DescriptorReferredTo/DescriptorName/String"
            )

            entry_combinations.append(
                {
                    "input_descriptor": {
                        "ui": in_descriptor_ui,
                        "name": in_descriptor_name,
                    },
                    "input_qualifier": {
                        "ui": in_qualifier_ui,
                        "name": in_qualifier_name,
                    },
                    "output_descriptor": {
                        "ui": out_descriptor_ui,
                        "name": out_descriptor_name,
                    },
                }
            )

        # See Related List
        see_related = []
        for related in record.findall(".//SeeRelatedDescriptor"):
            see_related.append(
                {
                    "ui": related.findtext("DescriptorReferredTo/DescriptorUI"),
                    "name": related.findtext(
                        "DescriptorReferredTo/DescriptorName/String"
                    ),
                }
            )

        # Concepts
        concepts = []
        for concept in record.findall(".//Concept"):
            concept_ui = concept.findtext("ConceptUI")
            concept_name = concept.findtext("ConceptName/String")
            registry_numbers = [rn.text for rn in concept.findall(".//RegistryNumber")]
            scope_note = concept.findtext("ScopeNote")
            related_registry_numbers = [
                rrn.text for rrn in concept.findall(".//RelatedRegistryNumber")
            ]

            # Concept Relations
            concept_relations = []
            for relation in concept.findall(".//ConceptRelation"):
                concept_relations.append(
                    {
                        "relation_name": relation.get("RelationName"),
                        "concept1_ui": relation.findtext("Concept1UI"),
                        "concept2_ui": relation.findtext("Concept2UI"),
                    }
                )

            # Terms
            terms = []
            for term in concept.findall(".//Term"):
                term_ui = term.findtext("TermUI")
                term_string = term.findtext("String")
                term_date_created = extract_date(term.find("DateCreated"))
                thesaurus_ids = [tid.text for tid in term.findall(".//ThesaurusID")]

                terms.append(
                    {
                        "term_ui": term_ui,
                        "term_string": term_string,
                        "date_created": term_date_created,
                        "thesaurus_ids": thesaurus_ids,
                    }
                )

            concepts.append(
                {
                    "concept_ui": concept_ui,
                    "concept_name": concept_name,
                    "registry_numbers": registry_numbers,
                    "scope_note": scope_note,
                    "related_registry_numbers": related_registry_numbers,
                    "concept_relations": concept_relations,
                    "terms": terms,
                }
            )

        # Build record object
        record_data = {
            "_index": index_name,
            "_id": descriptor_ui,
            "descriptor_ui": descriptor_ui,
            "descriptor_name": descriptor_name,
            "date_created": date_created,
            "date_revised": date_revised,
            "date_established": date_established,
            "allowable_qualifiers": qualifiers,
            "history_note": history_note,
            "online_note": online_note,
            "public_mesh_note": public_mesh_note,
            "annotation": annotation,
            "previous_indexing": previous_indexing,
            "pharmacological_actions": pharmacological_actions,
            "tree_numbers": tree_numbers,
            "entry_combinations": entry_combinations,
            "see_related": see_related,
            "concepts": concepts,
        }

        records.append(record_data)

    return records


def insert_to_elasticsearch(es, index_name, records):
    """Inserts records into Elasticsearch in bulk"""
    if records:
        helpers.bulk(es, records)
        es.indices.refresh(index=index_name)
        logger.info(f"Successfully inserted {len(records)} records into Elasticsearch.")


def check_es_is_alive(es):
    # Check Elasticsearch connection with retries
    max_retries = 3
    retry_delay = 3  # seconds

    for attempt in range(max_retries):
        if es.ping():
            logger.info("Elasticsearch is up and running.")
            return True
        else:
            logger.warning(
                f"Elasticsearch not available, retrying in {retry_delay} seconds... (Attempt {attempt + 1}/{max_retries})"
            )
            time.sleep(retry_delay)
    else:
        logger.error("Elasticsearch is not available after multiple attempts. Exiting.")
    return False


def create_mesh_keywords_index():
    es = get_es_client()
    index_name = settings.pubmed_mesh_index_name

    if not check_es_is_alive(es):
        return

    if not create_mesh_index_mapping(es, index_name):
        logger.info("Pubmed mesh terms index already exists.")
        return

    logger.info("Creating pubmed mesh terms mapping...")
    logger.debug("Parsing XML file...")
    mesh_records = parse_mesh_xml(
        es, index_name, file_path="/app/data/mesh/desc2025.xml"
    )

    logger.debug("Inserting into Elasticsearch...")
    insert_to_elasticsearch(es, index_name, mesh_records)

    logger.info("pubmed mesh terms are ready!")


if __name__ == "__main__":
    create_mesh_keywords_index()
