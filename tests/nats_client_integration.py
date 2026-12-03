#!/usr/bin/env python3
"""Client-library error semantics against the pinned NATS Go client."""
import base64
import os
import pathlib
import shutil
import struct
import subprocess
import tempfile
import unittest
from protocol_integration import ROOT
from security_integration import _crc16_xmodem, secured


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

    @unittest.skipUnless(shutil.which('go') and shutil.which('openssl'), 'requires Go and openssl')
    def test_nkey_queue_permissions_allow_responses_and_no_auth_user(self):
        with tempfile.TemporaryDirectory() as folder:
            key = pathlib.Path(folder) / 'user.pem'
            subprocess.run(['openssl', 'genpkey', '-algorithm', 'ED25519', '-out', str(key)],
                           check=True, capture_output=True)
            priv_der = subprocess.run(['openssl', 'pkey', '-in', str(key), '-outform', 'DER'],
                                      check=True, capture_output=True).stdout
            pub_der = subprocess.run(['openssl', 'pkey', '-in', str(key), '-pubout', '-outform', 'DER'],
                                     check=True, capture_output=True).stdout
            seed = priv_der[-32:]
            payload = bytes([20 << 3]) + pub_der[-32:]
            payload += struct.pack('<H', _crc16_xmodem(payload))
            pub_nkey = base64.b32encode(payload).decode('ascii').rstrip('=')

            config = {
                'no_auth_user': 'guest',
                'users': [
                    {'nkey': pub_nkey, 'subscribe': {'allow': ['svc.req workers']},
                     'allow_responses': {'max': 1, 'expires': '30s'}},
                    {'user': 'guest',
                     'publish': {'allow': ['svc.req']},
                     'subscribe': {'allow': ['_INBOX.>']}},
                ],
            }
            with secured(config) as (port, _):
                env = {
                    **os.environ,
                    'WISP_TEST_URL': f'nats://127.0.0.1:{port}',
                    'WISP_TEST_NKEY': pub_nkey,
                    'WISP_TEST_ED25519_SEED': seed.hex(),
                }
                result = subprocess.run(
                    ['go', 'test', '-run', 'TestWispNkeyAndAuthParity', '-count=1', '-v'],
                    cwd=ROOT/'profiling/bench', env=env,
                    capture_output=True, text=True, timeout=60,
                )
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


if __name__ == '__main__':
    unittest.main(verbosity=2)
