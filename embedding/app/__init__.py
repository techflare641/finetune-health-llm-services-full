import os

from settings import settings

os.environ["OMP_NUM_THREADS"] = settings.threads_count
