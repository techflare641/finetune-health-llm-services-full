import sentry_sdk
import uvicorn
from settings import settings

sentry_sdk.init(
    dsn=settings.sentry_dsn,
    environment=settings.sentry_environment,
)


def run():
    uvicorn.run(
        "api:app",
        host="0.0.0.0",
        port=settings.serving_port,
        reload=settings.test_mode,
        log_level=settings.log_level.lower(),
        workers=settings.serving_workers,
    )


if __name__ == '__main__':
    run()
