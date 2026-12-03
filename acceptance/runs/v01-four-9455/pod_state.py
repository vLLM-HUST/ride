import json, pathlib, os, ssl, urllib.request
sa=pathlib.Path("/var/run/secrets/kubernetes.io/serviceaccount")
print("SERVICE_ACCOUNT_MOUNT",sa.exists())
if sa.exists():
    ns=(sa/"namespace").read_text()
    cluster="ray-4010838d-df3c-4fca-bfac-86e1abd0c2b0"
    for path in [f"/api/v1/namespaces/{ns}/pods?labelSelector=ray.io%2Fcluster%3D{cluster}",f"/apis/ray.io/v1/namespaces/{ns}/rayclusters/{cluster}"]:
        try:
            req=urllib.request.Request("https://kubernetes.default.svc"+path,headers={"Authorization":"Bearer "+(sa/"token").read_text()})
            with urllib.request.urlopen(req,context=ssl.create_default_context(cafile=str(sa/"ca.crt")),timeout=8) as res:
                data=json.load(res)
            for row in data.get("items",[data]):
                m=row["metadata"]
                print("OBJECT",m["name"],m["uid"],m.get("labels"),row["spec"].get("nodeName"),row["status"].get("conditions"),[c.get("imageID") for c in row["status"].get("containerStatuses",[])],flush=True)
        except Exception as e: print("OBSERVATION_ERROR",path,str(e))
