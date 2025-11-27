import sentry_sdk
from settings import settings
from worker import start_worker

sentry_sdk.init(
    dsn=settings.sentry_dsn,
    environment=settings.sentry_environment,
)


def run():
    start_worker()


run()
