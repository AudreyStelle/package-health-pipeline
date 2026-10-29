from prefect import flow

from pipeline.extract import extract
from pipeline.load import load
from pipeline.score import score
from pipeline.transform import transform
from pipeline.validate import validate

@flow(name="jtr6rd-package-health-flow")
def package_health():
    extract()
    load()
    transform()
    validate()
    score()
    # Task 6 gets added here next

if __name__ == "__main__":
    package_health()
