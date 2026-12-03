from transformers import AutoTokenizer
from collections.abc import Mapping
import random
tok=AutoTokenizer.from_pretrained("/models/Qwen2.5-0.5B-Instruct",local_files_only=True)
rng=random.Random(842110)
ids=tok.encode(" ".join(str(rng.randrange(1000)) for _ in range(600)),add_special_tokens=False)
length=475
for i in range(6):
    msgs=[{"role":"user","content":tok.decode(ids[:length])}]
    encoded=tok.apply_chat_template(msgs,tokenize=True,add_generation_prompt=True)
    actual=len(encoded["input_ids"] if isinstance(encoded,Mapping) else encoded)
    print("TOKENIZER",type(encoded).__name__,len(encoded),length,actual,flush=True)
    length+=512-actual
