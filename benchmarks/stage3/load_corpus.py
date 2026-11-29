import json
import sys
import time
import urllib.request

worker = sys.argv[1]
count = int(sys.argv[2])
ids_file = sys.argv[3]

ids = []
for line in open(ids_file):
    line = line.strip()
    if line != "":
        ids.append(int(line))
ids = ids[:count]

data = {"book_ids": ids, "run_id": "load-" + str(int(time.time()))}
if len(sys.argv) > 4:
    data["source_url_template"] = sys.argv[4]
body = json.dumps(data).encode()
request = urllib.request.Request(worker + "/internal/tasks/crawl/batch", data=body, method="POST")
request.add_header("Content-Type", "application/json")
answer = json.loads(urllib.request.urlopen(request).read())
print("tasks queued:", answer["count"])

start = time.time()
while time.time() - start < 600:
    integrity = json.loads(urllib.request.urlopen(worker + "/internal/integrity").read())
    print(int(time.time() - start), "s  documents:", integrity["document_count"], " indexed:", integrity["indexed_book_count"])
    if integrity["indexed_book_count"] >= len(ids):
        print("done in", round(time.time() - start, 1), "s")
        break
    time.sleep(5)
