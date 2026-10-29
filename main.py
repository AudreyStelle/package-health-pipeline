from prefect import flow

from pipeline.extract import extract
from pipeline.load import load
from pipeline.plots import plots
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
    plots()

if __name__ == "__main__":
    package_health()
