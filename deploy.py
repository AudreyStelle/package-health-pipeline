"""Scheduled deployment (extended item): runs the flow at 06:00 UTC on the 28th of every month.

After the first full run, _LOADED exists, so every scheduled run is incremental.
Run:  python deploy.py   (keep it running; it serves the deployment and runs scheduled and manual runs)
"""
from main import package_health

if __name__ == "__main__":
    package_health.serve(
        name="monthly-incremental",
        cron="0 6 28 * *",            # minute 0, hour 6 (UTC), day 28, every month
        tags=["dp2", "incremental"],
        description="Incremental DP2 package-health run on the 28th of each month",
    )
