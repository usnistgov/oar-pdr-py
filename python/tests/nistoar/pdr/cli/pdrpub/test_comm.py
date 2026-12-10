"""
test common pubpdr command functions
"""
import os, sys, logging, argparse, pdb, time, json, shutil, tempfile, re
import unittest as test
from unittest import mock
from pathlib import Path

from nistoar.pdr.cli.pdrpub import comm, cmd

# This method will be used by the mock to replace requests.get
# Thanks to Johannes Fahrenkrug for the code this function is based on
# (https://stackoverflow.com/questions/15753390/how-can-i-mock-requests-and-the-response)
class MockResponse:
    def __init__(self, json_data, status_code, reason):
        self.json_data = json_data
        self.status_code = status_code
        self.reason = reason

    def json(self):
        return self.json_data

def mock_get_status(state=None, *args, **kw):
    if state is None:
        return MockResponse({"message": "not found"}, 404, "Not Found")
    if state:
        return MockResponse({"state": state}, 200, "OK")

def mock_get_status_true(*args, **kw):
    return mock_get_status("pending")
def mock_get_status_false(*args, **kw):
    return mock_get_status("published")
def mock_get_status_notfound(*args, **kw):
    return mock_get_status()

class TestPubpdrCommonFunctionns(test.TestCase):

    def_endpt = "http://example.com/pdp/"

    def setUp(self):
        self.argparser = cmd.define_prog_opts("tstpub")
        self.args = self.argparser.parse_args("".split())
        self.cfg = {
            "service_endpoint": self.def_endpt,
            "convention": "pdp1",
            "auth": {
                "auth_key": 'TSTKEY'
            }
        }

    def test_create_pdp_client(self):
        # no auth
        cfg = {
            "service_endpoint": self.def_endpt,
            "convention": "pdp1"
        }
        args = self.argparser.parse_args("".split())

        cli = comm.create_pdp_client(args, cfg)
        self.assertIsNotNone(cli)
        self.assertEqual(cli.baseurl, self.def_endpt+'pdp1/')
        self.assertEqual(cli.authcfg, {})

        del cfg['convention']
        args = self.argparser.parse_args("".split())
        cli = comm.create_pdp_client(args, cfg)
        self.assertIsNotNone(cli)
        self.assertEqual(cli.baseurl, self.def_endpt)
        self.assertEqual(cli.authcfg, {})

        cfg['convention'] = 'pdp5'
        cfg['auth'] = { "auth_key": 'TSTKEY' }
        args = self.argparser.parse_args(["-P", self.def_endpt+'pdp0'])
        cli = comm.create_pdp_client(args, cfg)
        self.assertIsNotNone(cli)
        self.assertEqual(cli.baseurl, self.def_endpt+'pdp0/')
        self.assertEqual(cli.authcfg, cfg['auth'])

        args = self.argparser.parse_args(["-P", self.def_endpt, '-C', 'pdp0'])
        cli = comm.create_pdp_client(args, cfg)
        self.assertIsNotNone(cli)
        self.assertEqual(cli.baseurl, self.def_endpt+'pdp0/')
        self.assertEqual(cli.authcfg, cfg['auth'])

        args = self.argparser.parse_args(['-C', 'pdp0'])
        cli = comm.create_pdp_client(args, cfg)
        self.assertIsNotNone(cli)
        self.assertEqual(cli.baseurl, self.def_endpt+'pdp0/')
        self.assertEqual(cli.authcfg, cfg['auth'])

    @mock.patch('nistoar.pdr.publish.client.pdp.requests.request', side_effect=mock_get_status_true)
    def test_sip_is_open_true(self, get):
        cli = comm.create_pdp_client(self.args, self.cfg)
        self.assertTrue(comm.sip_is_open("mds2-4000", cli))

    @mock.patch('nistoar.pdr.publish.client.pdp.requests.request', side_effect=mock_get_status_false)
    def test_sip_is_open_false(self, get):
        cli = comm.create_pdp_client(self.args, self.cfg)
        self.assertFalse(comm.sip_is_open("mds2-4000", cli))

    @mock.patch('nistoar.pdr.publish.client.pdp.requests.request', side_effect=mock_get_status_notfound)
    def test_sip_is_open_notfound(self, get):
        cli = comm.create_pdp_client(self.args, self.cfg)
        self.assertFalse(comm.sip_is_open("mds2-4000", cli))

    def test_determine_sipid(self):
        self.assertEqual(comm.determine_sipid("mds2-3205"), "mds2:3205")
        self.assertEqual(comm.determine_sipid("mds3-5205"), "mds3:5205")
        self.assertEqual(comm.determine_sipid("mds3-5205-vx"), "mds3:5205-vx")
        self.assertEqual(comm.determine_sipid("mds0is2832"), "mds0is2832")
        self.assertEqual(comm.determine_sipid("19A9D7193F868BDDE0531A57068151D21431"), "mds2:1431")
        self.assertEqual(comm.determine_sipid("19A9D7193F868BDDE0531A57068151DF243"), "mds2:0243")

        
        
        


        

if __name__ == '__main__':
    test.main()


