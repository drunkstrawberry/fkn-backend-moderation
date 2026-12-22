import asyncio

from jobs.cron import run
from repositories.maintenance import cleanup

if __name__ == "__main__":
    raise SystemExit(asyncio.run(run("cleanup", cleanup)))
