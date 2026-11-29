import sys
import threading
import time
import urllib.request

from results import save_result

url = sys.argv[1]
label = sys.argv[2]
client_counts = sys.argv[3].split(",")
seconds = 20
if len(sys.argv) > 4:
    seconds = int(sys.argv[4])

words = ["love", "war", "king", "sea", "night", "death", "garden", "ship", "gold", "river"]


def client(number, end_time, result):
    i = number
    while time.time() < end_time:
        word = words[i % len(words)]
        i = i + 1
        start = time.time()
        try:
            response = urllib.request.urlopen(url + "/api/v1/search?q=" + word, timeout=10)
            response.read()
            worker = response.headers.get("X-Served-By", "unknown")
            result["latencies"].append((time.time() - start) * 1000)
            result["workers"][worker] = result["workers"].get(worker, 0) + 1
        except Exception:
            result["errors"] = result["errors"] + 1


run_id = label + "-" + str(int(time.time()))
levels = []

for count in client_counts:
    count = int(count)
    results = []
    threads = []
    end_time = time.time() + seconds
    for number in range(count):
        result = {"latencies": [], "workers": {}, "errors": 0}
        results.append(result)
        thread = threading.Thread(target=client, args=(number, end_time, result))
        threads.append(thread)
        thread.start()
    for thread in threads:
        thread.join()

    latencies = []
    workers = {}
    errors = 0
    for result in results:
        latencies = latencies + result["latencies"]
        errors = errors + result["errors"]
        for worker in result["workers"]:
            workers[worker] = workers.get(worker, 0) + result["workers"][worker]

    latencies.sort()
    ok = len(latencies)
    p95 = 0
    if ok > 0:
        p95 = latencies[int(ok * 0.95)]

    level = {
        "clients": count,
        "requests_ok": ok,
        "errors": errors,
        "req_per_s": round(ok / seconds, 1),
        "p95_ms": round(p95, 1),
        "served_by": workers,
    }
    levels.append(level)
    print(count, "clients:", level["req_per_s"], "req/s, p95", level["p95_ms"], "ms, errors", errors, workers)

path = save_result(run_id, "search", {"label": label, "url": url, "seconds": seconds, "levels": levels})
print("saved", path)
