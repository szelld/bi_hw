"""Egy napi partíció kézi indítása a Dagster GraphQL API-n (pl. hibainjektálás bemutatásához).

    python scripts/launch_day.py 2018-08-16            # a nap újrafuttatása (idempotens)
    python scripts/launch_day.py 2018-08-16 --fault    # szándékosan hibás adag: a GX-kapunak meg kell fognia

Csak a standard könyvtárat használja.
"""
import json
import os
import sys
import urllib.request

DAGSTER = os.environ.get("DAGSTER_URL", "http://localhost:3000")

MUTATION = """
mutation Launch($params: ExecutionParams!) {
  launchPipelineExecution(executionParams: $params) {
    __typename
    ... on LaunchRunSuccess { run { runId status } }
    ... on PythonError { message }
    ... on RunConfigValidationInvalid { errors { message } }
    ... on InvalidSubsetError { message }
  }
}
"""


def graphql(query: str, variables: dict | None = None) -> dict:
    request = urllib.request.Request(
        f"{DAGSTER}/graphql",
        data=json.dumps({"query": query, "variables": variables or {}}).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=60) as response:
        return json.loads(response.read())


def main() -> int:
    if len(sys.argv) < 2:
        print(__doc__)
        return 2
    day, fault = sys.argv[1], "--fault" in sys.argv
    repos = graphql("{ repositoriesOrError { ... on RepositoryConnection { nodes { name location { name } } } } }")
    repo = repos["data"]["repositoriesOrError"]["nodes"][0]
    params = {
        "selector": {"repositoryLocationName": repo["location"]["name"], "repositoryName": repo["name"], "pipelineName": "daily_job"},
        "runConfigData": {"ops": {"olist_daily_events": {"config": {"inject_fault": fault}}}},
        "executionMetadata": {"tags": [{"key": "dagster/partition", "value": day}, {"key": "replay", "value": "manual-fault" if fault else "manual"}]},
    }
    result = graphql(MUTATION, {"params": params})["data"]["launchPipelineExecution"]
    print(json.dumps(result, ensure_ascii=False))
    return 0 if result["__typename"] == "LaunchRunSuccess" else 1


if __name__ == "__main__":
    sys.exit(main())
