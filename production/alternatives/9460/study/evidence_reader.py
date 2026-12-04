"""Export one allowlisted immutable study artifact from its allocated Coder workspace."""
import argparse
import json
import sys
from bridge import HERE,STUDY,check,current,sha

if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--expected-run",required=True)
    parser.add_argument("--expected-binding",required=True)
    parser.add_argument("--path",required=True)
    parser.add_argument("--offset",required=True,type=int)
    args=parser.parse_args()
    active,_=current(args.expected_run)
    campaign=STUDY/active["run"]
    check(campaign.is_dir() and not campaign.is_symlink() and campaign.stat().st_mode&0o077==0,
          "unowned campaign directory")
    root=campaign/"study"
    check(sha(root/"binding.json")==args.expected_binding,"wrong binding")
    sys.path.insert(0,str(HERE/"production/serving"))
    from export import page
    print(json.dumps(page(root,args.path,args.offset,256*1024),separators=(",",":")))
