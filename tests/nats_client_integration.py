#!/usr/bin/env python3
"""Client-library error semantics against the pinned NATS Go client."""
import os
import shutil
import subprocess
import unittest
from protocol_integration import ROOT
from security_integration import secured


class NatsClientTests(unittest.TestCase):
    @unittest.skipUnless(shutil.which('go'), 'requires Go')
    def test_typed_auth_and_nonfatal_permission_errors(self):
        config = {'users':[{'user':'restricted', 'password':'pw',
                            'publish':{'allow':['allowed','missing']}, 'subscribe':{'allow':['allowed','_INBOX.>']}}]}
        with secured(config) as (port, _):
            result = subprocess.run(['go','test','-run','TestWispClientErrors','-count=1','-v'],
                cwd=ROOT/'profiling/bench', env={**os.environ, 'WISP_TEST_URL':f'nats://127.0.0.1:{port}'},
                capture_output=True, text=True, timeout=60)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


if __name__ == '__main__':
    unittest.main(verbosity=2)
