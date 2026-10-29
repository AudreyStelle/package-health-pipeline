from prefect import flow

from pipeline.extract import extract
from pipeline.load import load
from pipeline.transform import transform
from pipeline.validate import validate

@flow(name="jtr6rd-package-health-flow")
def package_health():
    extract()
    load()
    transform()
    validate()
    # Tasks 5-6 get added here as we build them

if __name__ == "__main__":
    package_health()
