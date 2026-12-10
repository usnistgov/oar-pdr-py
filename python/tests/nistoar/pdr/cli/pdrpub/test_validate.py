"""
test pdrpub command validate
"""
import os, sys, logging, argparse, pdb, time, json, shutil, tempfile, re
import unittest as test
from unittest import mock
from pathlib import Path

from nistoar.pdr.cli.pdrpub import cmd, validate
from nistoar.pdr.utils.io import read_nerd, write_json
from nistoar.pdr.utils.cli import CommandFailure

tmpdir = tempfile.TemporaryDirectory(prefix="_test_publish.")
testdir = Path(__file__).parents[0]
pdrdir = Path(__file__).resolve().parents[2]
datadir = pdrdir / "publish" / "data"
presdatadir = pdrdir / "preserve" / "data"
rmmdir = pdrdir / "describe" / "data" / "rmm-test-archive"
basedir = pdrdir.parents[3]
ormdir = basedir / "metadata"
schemadir = ormdir / "model"

loghdlr = None
rootlog = None
def setUpModule():
    global loghdlr
    global rootlog
    rootlog = logging.getLogger()
    rootlog.setLevel(logging.DEBUG)
    loghdlr = logging.FileHandler(os.path.join(tmpdir.name,"test_publish.log"))
    loghdlr.setLevel(logging.DEBUG)
    loghdlr.setFormatter(logging.Formatter("%(levelname)s: %(message)s"))
    rootlog.addHandler(loghdlr)
    rootlog.setLevel(logging.DEBUG)

def tearDownModule():
    global loghdlr
    if loghdlr:
        if rootlog:
            rootlog.removeHandler(loghdlr)
            loghdlr.flush()
            loghdlr.close()
        loghdlr = None
    tmpdir.cleanup()

class TestValidateCommand(test.TestCase):

    def setUp(self):
        self.tempdir = tempfile.TemporaryDirectory(prefix="work.", dir=tmpdir.name)
        argparser = cmd.define_prog_opts("pdrpub", "", None)
        self.cmd = cmd.PDRPubSuite("pdrpub", {}, argparser)
        self.cmd.load_subcommand(validate)

    def tearDown(self):
        self.tempdir.cleanup()

    def test_parse(self):
        args = self.cmd.parse_args(f"-q validate --schema-dir /app/pdr/etc/schemas goob.json".split())
        self.assertTrue(args.quiet)
        self.assertEqual(args.schemadir, "/app/pdr/etc/schemas")
        self.assertEqual(args.sip, "goob.json")

        args = self.cmd.parse_args(f"-q validate sip".split())
        self.assertTrue(args.quiet)
        self.assertIsNone(args.schemadir)
        self.assertEqual(args.sip, "sip")

    def test_validate_file_pass(self):
        nerdf = datadir/"ncnrexp0.json"
        args = self.cmd.parse_args(f"-q validate --schema-dir {str(schemadir)} {str(nerdf)}".split())
        try:
            self.cmd.execute(args, {})
        except CommandFailure as ex:
            self.fail("validate command exited with status="+str(ex.stat))

    def test_validate_file_fail(self):
        infile = datadir/"ncnrexp0.json"
        nerd = read_nerd(infile)
        nerd['description'] = "Hah!"
        nerdf = os.path.join(self.tempdir.name, "sip.json")
        write_json(nerd, nerdf)

        args = self.cmd.parse_args(f"-q validate --schema-dir {str(schemadir)} {str(nerdf)}".split())
        try:
            self.cmd.execute(args, {})
            self.fail("validate command failed to catch error"+str(ex.stat))
        except CommandFailure as ex:
            self.assertEqual(ex.stat, 1)

    def test_validate_badjson(self):
        nerdf = os.path.join(self.tempdir.name, "sip.json")
        with open(nerdf, 'w') as fd:
            print('{ "_schema": "boo!" "@id": "expired" }', file=fd)

        args = self.cmd.parse_args(f"-q validate --schema-dir {str(schemadir)} {str(nerdf)}".split())
        try:
            self.cmd.execute(args, {})
            self.fail("validate command failed to catch JSON syntax error"+str(ex.stat))
        except CommandFailure as ex:
            self.assertEqual(ex.stat, 1)

    def test_validate_sipdir(self):
        sipdir = presdatadir / "samplembag"
        
        args = self.cmd.parse_args(f"-q validate --schema-dir {str(schemadir)} {str(sipdir)}".split())
        try:
            self.cmd.execute(args, {})
        except CommandFailure as ex:
            self.fail("validate command exited with status="+str(ex.stat))


        

if __name__ == '__main__':
    test.main()
    
