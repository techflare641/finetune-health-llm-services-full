from pyspark.ml import Transformer
from ingestor.extractors.specialty_docs import (
    delete_existing_index,
    get_specialty_indexes,
    index_available_specialties,
    recreate_indices,
    get_index_metadata,
    get_downloaded_files
)
from pyspark.sql import DataFrame

class GetDownloadedFiles(Transformer):
    def __init__(self, extract_folder):
        super().__init__()
        self.extract_folder = extract_folder

    def _transform(self, df):
        files = get_downloaded_files(self.extract_folder)
        return df.sparkSession.createDataFrame([(f,) for f in files], ["file_path"])


class CreateAvailableSpecialtiesIndex(Transformer):
    def __init__(self, es_client):
        super().__init__()
        self.client = es_client

    def _transform(self, df):
        delete_existing_index(self.client)
        specialty_indexes = get_specialty_indexes(self.client)
        available_specialties = [
            get_index_metadata(self.client, index) for index in specialty_indexes
        ]
        index_available_specialties(self.client, available_specialties)
        return df


class RecreateSpecialtyIndices(Transformer):
    def __init__(self, client, index_names, index_settings):
        super().__init__()
        self.client = client
        self.index_names = index_names
        self.index_settings = index_settings

    def _transform(self, dataset: DataFrame) -> DataFrame:
        recreate_indices(self.client, self.index_names, self.index_settings)
        return dataset
