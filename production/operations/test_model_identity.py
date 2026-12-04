from model_identity import inventory

def test_changed_tokenizer_or_weights_invalidates_lock(tmp_path):
    for name in ('config.json','tokenizer.json','model.safetensors'):
        (tmp_path/name).write_bytes(b'x')
    first=inventory(tmp_path)
    (tmp_path/'tokenizer.json').write_bytes(b'y')
    second=inventory(tmp_path)
    assert second['sha256']!=first['sha256']
    (tmp_path/'model.safetensors').write_bytes(b'z')
    assert inventory(tmp_path)['sha256']!=second['sha256']
