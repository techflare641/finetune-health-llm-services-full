from itertools import islice

from helpers.logs import logger


class BaseStage:
    def __init__(self, **settings):
        self.settings = settings

    def load(self):
        pass

    def get_setting(self, key, default=None):
        return self.settings.get(key, default)

    def process(self, data):
        i = 0
        for index, s in enumerate(data):
            yield self.transform(s, index=index)
            i = index + 1
        logger.debug(f"Stage {self.__class__.__name__} processed {i} rows.")

    def format(self, data):
        return data

    def process_and_format(self, data):
        return self.format(self.process(data))

    def transform(self, row, index):
        return row

    def batch_iterable(self, iterable, batch_size):
        """Yield successive batches from any iterable."""
        iterator = iter(iterable)
        while True:
            batch = list(islice(iterator, batch_size))
            if not batch:
                break
            yield batch

    def batch_list(self, lst, batch_size):
        """Yield successive batches from the list."""
        for i in range(0, len(lst), batch_size):
            yield lst[i : i + batch_size]
