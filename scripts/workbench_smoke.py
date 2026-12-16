"""Exercise the running local workbench API, with a restart between commands."""
import argparse
import copy
import json
from pathlib import Path
import time
from urllib.request import Request, urlopen


ROOT = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=["train", "verify"])
    parser.add_argument("--base", default="http://127.0.0.1:8080")
    parser.add_argument("--state", type=Path, required=True)
    args = parser.parse_args()
    example = json.loads((ROOT / "web/public/example.json").read_text())

    def call(path, method="GET", payload=None):
        encoded = None if payload is None else json.dumps(payload).encode()
        request = Request(args.base + path, data=encoded, method=method)
        if encoded is not None:
            request.add_header("Content-Type", "application/json")
        with urlopen(request, timeout=15) as response:
            return json.load(response)

    session = call("/api/v1/session")
    project = "/api/v1/projects/" + session["Projects"][0]["ID"]
    assets = {"Connection": session["Connections"][0]}

    def finish(job):
        for _ in range(200):
            status = call(f"{project}/jobs/{job['ID']}")
            if status["Status"] == "succeeded":
                return status
            if status["Status"] not in ("queued", "running"):
                raise RuntimeError(status)
            time.sleep(.1)
        raise TimeoutError(job["ID"])

    def train(twin_id, dataset):
        saved = call(project + "/datasets", "POST", dataset)
        training = copy.deepcopy(example["Training"])
        training.update(DatasetID=saved["ID"], Replicates=20)
        for mapping in training["Mappings"]:
            mapping.update(assets)
        endpoint = f"{project}/twins/{twin_id}"
        review = call(endpoint + "/training-preview", "POST", training)
        assert sum(len(edge.get("Measured") or []) for edge in review) == 2
        return finish(call(endpoint + "/train", "POST", training))["VersionID"]

    def predict(twin_id, version, case):
        request = {
            "VersionID": version,
            "Inputs": example["Scenarios"][case],
            "Targets": [
                {"stage": "filtration", "port": "filtrate_volume"},
                {"stage": "polishing", "port": "polished_product_mass"},
            ],
            "Level": .9,
            "Seed": 42,
        }
        job = call(f"{project}/twins/{twin_id}/predict", "POST", request)
        result = finish(job)["Result"]
        assert len(result["Outputs"]) == len(result["Bounds"]) == 2
        assert all(lower <= upper for bound in result["Bounds"]
                   for lower, upper in zip(bound["Lower"], bound["Upper"]))
        return result

    if args.phase == "train":
        plan = call(project + "/compile", "POST", example["Spec"])
        assert len(plan["steps"]) == 3
        twin = call(project + "/twins", "POST", {"Name": "Filtration smoke test", "Spec": example["Spec"]})
        version = train(twin["ID"], example["Dataset"])
        result = predict(twin["ID"], version, 0)
        args.state.write_text(json.dumps({"twin": twin["ID"], "version": version, "result": result}))
        print("Compiled the twin, previewed batch alignment, trained, and ran the first scenario.")
    else:
        saved = json.loads(args.state.read_text())
        twin, original = saved["twin"], saved["version"]
        assert predict(twin, original, 0) == saved["result"]
        predict(twin, original, 1)
        revised = copy.deepcopy(example["Dataset"])
        revised["Name"] += " revised"
        revised["Tables"]["polishing"]["Columns"][1]["Values"][0] += 1
        replacement = train(twin, revised)
        assert replacement != original
        predict(twin, replacement, 1)
        assert predict(twin, original, 0) == saved["result"]
        page1 = call(project + "?jobsLimit=1")
        assert len(page1["Jobs"]) == 1 and page1["TotalJobs"] >= 2 and page1.get("NextJobsCursor"), page1
        page2 = call(project + f"?jobsLimit=1&jobsCursor={page1['NextJobsCursor']}")
        assert len(page2["Jobs"]) == 1 and page2["Jobs"][0]["ID"] != page1["Jobs"][0]["ID"], page2
        members = call(project + "/members")
        assert any(m["Role"] == "owner" for m in members), members
        print("Reopened the workspace, ran a second scenario, retrained, verified pagination & members, and reproduced the original prediction.")


if __name__ == "__main__":
    main()
