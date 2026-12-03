import json,urllib.parse,urllib.request
pod='ray-4010838d-df3c-4fca-bfac-86e1abd0c2b0-.*'
query='kube_pod_container_info{pod=~"'+pod+'"}'
url="http://prometheus-server.monitoring.svc.cluster.local/api/v1/query?"+urllib.parse.urlencode({"query":query})
with urllib.request.urlopen(url,timeout=10) as response:data=json.load(response)
print("IMAGE_INFO",json.dumps([{k:r["metric"].get(k) for k in ("pod","namespace","container","image","image_id")} for r in data["data"]["result"]]))
