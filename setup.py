from setuptools import find_packages, setup

setup(
    name="dagster-modal-serverless-pipeline",
    version="0.1.0",
    packages=find_packages(where="src"),
    package_dir={"": "src"},
    python_requires=">=3.10",
    install_requires=[
        "dagster>=1.9.0",
        "dagster-webserver>=1.9.0",
        "dagster-aws>=0.25.0",
        "dagster-modal>=0.0.2",
        "dagster-openai>=0.25.0",
        "dagster-pipes>=1.9.0",
        "modal>=0.67.0",
        "feedparser>=6.0.0",
        "openai>=1.0.0",
        "tiktoken>=0.5.0",
        "yagmail>=0.15.0",
        "boto3>=1.26.0",
    ],
)
