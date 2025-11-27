import logging
import sys

from settings import settings

logger = logging.getLogger(settings.logger_name)
logger.setLevel(logging.getLevelName(settings.log_level))
handler = logging.StreamHandler(sys.stdout)
formatter = logging.Formatter("%(asctime)s - %(name)s - %(levelname)s - %(message)s")
handler.setFormatter(formatter)
logger.addHandler(handler)
