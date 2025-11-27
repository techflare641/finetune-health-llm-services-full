from helpers.logs import logger


class BasePipeline:
    def __init__(self, stages):
        self.stages = stages
        self.load()

    def load(self):
        # load stages
        for s in self.stages:
            s.load()

    def process(self, data):
        for s in self.stages:
            logger.info(f"Process stage {s.__class__.__name__}")
            data = s.process_and_format(data)
        return data
