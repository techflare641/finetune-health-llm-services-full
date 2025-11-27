import os
from abc import abstractmethod
from multiprocessing import Queue
from queue import Empty
from typing import Dict

import sparknlp_jsl
from logs import logger
from settings import settings
from sparknlp_display import style_utils
from tools.utils import clean_export_data

style_utils.STYLE_CONFIG_ENTITIES = ""


class BaseTool:
    def __init__(self, results_queue):
        self._queue = Queue()
        self._results_queue = results_queue
        self._tool_name = str(self.__class__.__name__)
        self._pipeline = None
        self._spark = None

    @property
    def spark(self):
        if not self._spark:
            logger.info(f"Spark NLP_JSL Version : {sparknlp_jsl.version()}")
            os.environ.update({"SPARK_NLP_LICENSE": settings.license_key})
            self._spark = sparknlp_jsl.start(settings.license_secret)
        return self._spark

    @property
    def pipeline(self):
        if not self._pipeline:
            self.spark  # load spark
            self._pipeline = self.load()
        return self._pipeline

    @property
    def name(self):
        return self._tool_name

    @abstractmethod
    def load(self):
        pass

    @abstractmethod
    def annotate(self, input: str):
        pass

    def process(self, input: str, configs: Dict[str, str]):
        df = self.annotate(input, configs)
        result = self.get_result(df, configs)
        meta = self.get_meta(df, configs)
        return result, meta

    def to_csv(self, data):
        if len(data) == 0:
            return None
        data = clean_export_data(data)
        headers = list(data[0].keys())
        csv_string = ",".join(headers) + "\n"
        for item in data:
            values = map(lambda k: str(item.get(k, "")), headers)
            values = map(
                lambda v: '"' + (v.replace('"', '"')) + '"' if "," in v else v, values
            )
            csv_string += ",".join(values) + "\n"
        return csv_string

    @abstractmethod
    def get_meta(self, df):
        pass

    @abstractmethod
    def get_result(self, df) -> str:
        pass

    def run(self):
        while True:
            logger.debug(f"Tool {self.name} waitting for new task.")
            uuid, input, configs = self._queue.get()
            logger.debug(f"Tool {self.name} new task received.")
            if uuid is None and input is None:
                break
            try:
                result = self.process(input, configs)
                self._results_queue.put(("RESULT", uuid, result))
            except Exception as e:
                logger.exception(f"Tool {self.name} Failed.", exc_info=e)
                self._results_queue.put(("ERROR", uuid, e))
        logger.debug(f"Tool {self.name} stopped.")

    def put(self, task):
        return self._queue.put(task)

    def stop(self, force=False):
        logger.debug(f"Stopping {self.name}.")
        if force:
            while not self._queue.empty():
                try:
                    self._queue.get_nowait()
                    self._queue.task_done()
                except Empty:
                    break
        self._queue.put((None, None))
