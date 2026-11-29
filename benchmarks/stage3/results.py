import json
import os
import time


def save_result(run_id, name, data):
    os.makedirs("results", exist_ok=True)
    path = "results/" + run_id + "_" + name + ".json"
    with open(path, "w") as file:
        json.dump(data, file, indent=2)
    with open("results/runs.csv", "a") as index:
        index.write(run_id + "," + name + "," + time.strftime("%Y-%m-%d %H:%M:%S") + "," + path + "\n")
    return path
