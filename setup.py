"""Setup cbers-2-stac."""

from pathlib import Path

from setuptools import find_packages, setup

HERE = Path(__file__).resolve().parent


def lambda_requirements() -> list[str]:
    """
    Return the requirements of every lambda bundle.

    These are the same requirements.txt files that pip-on-lambdas.sh installs
    into each lambda directory, so tests run against the bundles' own pins.
    """
    reqs = []
    for req_file in sorted(HERE.glob("cbers2stac/*/requirements.txt")):
        for line in req_file.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#"):
                reqs.append(line)
    return reqs


with open("README.md", encoding="utf-8") as f:
    long_description = f.read()

inst_reqs = [
    "boto3",
    "jsonschema",
]

extra_reqs = {
    "dev": [
        "awscli",
        "awscli-local",
    ],
    "test": [
        "pydantic",
        "pydantic-settings",
        "pytest",
        "pytest-cov",
        "pre-commit",
        "pylint",
        "pystac[validation]==0.5.6",
        "tox",
        "docker",
        "retry",
        # Packages used by the lambdas, read from their requirements.txt files.
        # Changes to the opensearch-py pin must also be reflected in the pre-commit
        # mypy additional dependencies.
        *lambda_requirements(),
    ],
    "deploy": ["pydantic", "pydantic-settings", "aws-cdk-lib", "constructs", "docker"],
}

ENTRY_POINTS = """
[console_scripts]
cb2stac-redrive-sqs=utils.redrive_sqs_queue:main
cb2stac-archive-stats=utils.archive_stats:main
cb2stac-api-usage=utils.api_usage:main
"""

setup(
    name="cbers-2-stac",
    version="0.0.0",
    description="STAC service for CBERS and Amazonia data on AWS",
    long_description=long_description,
    long_description_content_type="text/markdown",
    python_requires=">=3.14",
    author="Frederico Liporace (Scitekno)",
    author_email="liporace@scitekno.com.br",
    url="https://github.com/fredliporace/cbers-2-stac",
    packages=find_packages(exclude=["tests*"]),
    zip_safe=False,
    install_requires=inst_reqs,
    extras_require=extra_reqs,  # type: ignore[arg-type]
    entry_points=ENTRY_POINTS,
)
