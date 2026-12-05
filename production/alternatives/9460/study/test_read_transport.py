import io
import json
import subprocess
import unittest
from unittest.mock import patch

from read_transport import retry, stream_to


class ArchiveResumeTests(unittest.TestCase):
    @patch("read_transport.time.sleep")
    def test_interrupted_transport_cannot_leave_trailing_partial_archive(self,_):
        chunks=iter((b"interrupted-long-output",b"intact"))
        def source(command,stdout,stderr):
            chunk=next(chunks)
            stdout.write(chunk)
            if chunk.startswith(b"interrupted"):
                raise subprocess.CalledProcessError(255,command)
        target=io.BytesIO()
        stream_to(source,["read-only"],target)
        self.assertEqual(target.getvalue(),b"intact")

    def test_integrity_error_is_not_a_read_retry(self):
        calls=[]
        def source():
            calls.append(1)
            raise ValueError("changed content hash")
        with self.assertRaisesRegex(ValueError,"content hash"):retry(source,delay=0)
        self.assertEqual(calls,[1])

    def test_engine_reader_rejects_persistent_bad_json(self):
        fragments=iter(("","{","{bad"))
        with self.assertRaises(json.JSONDecodeError):
            retry(lambda:json.loads(next(fragments)),delay=0,attempts=3)


if __name__=="__main__":unittest.main()
