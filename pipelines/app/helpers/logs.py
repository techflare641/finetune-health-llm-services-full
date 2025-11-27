import logging
import os
import warnings

from urllib3.exceptions import InsecureRequestWarning

warnings.simplefilter("ignore", InsecureRequestWarning)

from .settings import settings

os.environ["TF_CPP_MIN_LOG_LEVEL"] = "3"

logging.basicConfig(format="%(asctime)s - %(levelname)s: %(message)s", level="WARN")
logger = logging.getLogger(settings.logger_name)

if settings.log_file:
    os.makedirs(os.path.dirname(settings.log_file), exist_ok=True)
    fh = logging.FileHandler(settings.log_file)
    logger.addHandler(fh)

logger.setLevel(logging.getLevelName(settings.log_level))


# disable apscheduler warning log
class ApschedulerWarnFilter(logging.Filter):
    def filter(self, record):
        return "maximum number of running instances reached" not in record.msg


logging.getLogger("apscheduler.scheduler").addFilter(ApschedulerWarnFilter())
