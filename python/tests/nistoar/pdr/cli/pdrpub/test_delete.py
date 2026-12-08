"""
test pdrpub command delete
"""
import os, sys, logging, argparse, pdb, time, json, shutil, tempfile, re
import unittest as test
from unittest import mock
from pathlib import Path
import importlib.util as imputil

from nistoar.pdr.cli.pdrpub import cmd, delete
from nistoar.pdr.public.sim import repo
from nistoar.pdr.utils.io import read_nerd, write_json
from nistoar.pdr.publish.client import PDPPublishingClient
import nistoar.pdr.preserve.bagit.builder as bldr
from nistoar.pdr.preserve.bagit.bag import NISTBag

tmpdir = tempfile.TemporaryDirectory(prefix="_test_publish.")
testdir = Path(__file__).parents[0]
pdrdir = Path(__file__).resolve().parents[2]
datadir = pdrdir / "publish" / "data"
rmmdir = pdrdir / "describe" / "data" / "rmm-test-archive"
storedir = pdrdir / "distrib" / "data"
basedir = pdrdir.parents[3]
ormdir = basedir / "metadata"
ncnrnerd = datadir / "ncnrexp0.json"
assert storedir.is_dir()

# import some common test functions
pdpsrvr = sys.modules.get("pdpsrvr")
if not pdpsrvr:
    spec = imputil.spec_from_file_location("pdpsrvr", testdir/"pdpsrvr.py")
    if not spec or not spec.loader:
        raise ImportError("failed to import test pdpsrv module")
    pdpsrvr = imputil.module_from_spec(spec)
    spec.loader.exec_module(pdpsrvr)
    sys.modules["pdpsrvr"] = pdpsrvr

port = 9991
uwsgi_opts = "--plugin python3"
if os.environ.get("OAR_UWSGI_OPTS") is not None:
    uwsgi_opts = os.environ['OAR_UWSGI_OPTS']

def startServices(authmeth=None):
    tdir = tmpdir.name
    srvport = port
    uwsgiscript = repo.__file__
    pidfile = os.path.join(tdir,"simsrv"+str(srvport)+".pid")
    
    cmd = "uwsgi --daemonize {0} {1} --http-socket :{2} --set-ph readonly=False " \
          "--wsgi-file {3} --pidfile {4} --set-ph bagdir={5} --set-ph archive_dir={6} " \
          "--set-ph baseurl=http://localhost:{2}/"
    cmd = cmd.format(os.path.join(tdir,"simreposrv.log"), uwsgi_opts, srvport,
                     uwsgiscript, pidfile, storedir, rmmdir)
    os.system(cmd)

    srvport += 1
    pidfile = os.path.join(tdir,"pdpsrv"+str(srvport)+".pid")
    uwsgiscript = pdpsrvr.make_pdp_uwsgi_script(Path(tdir), storedir)
    
    pidfile = os.path.join(tdir,"pdpsrv"+str(srvport)+".pid")
    cmd = "uwsgi --daemonize {0} {1} --http-socket :{2} --wsgi-file {3} --pidfile {4} " \
          .format(os.path.join(tdir, "pdpsrv.log"), uwsgi_opts, srvport, uwsgiscript, pidfile)
    os.system(cmd)

def stopServices():
    tdir = tmpdir.name
    srvport = port

    pidfile = os.path.join(tdir,"simsrv"+str(srvport)+".pid")
    if os.path.exists(pidfile):
        cmd = "uwsgi --stop {0}".format(pidfile)
        os.system(cmd)

    srvport += 1
    pidfile = os.path.join(tdir,"pdpsrv"+str(srvport)+".pid")
    if os.path.exists(pidfile):
        cmd = "uwsgi --stop {0}".format(pidfile)
        os.system(cmd)

    time.sleep(1)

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
    startServices()
    rootlog.setLevel(logging.DEBUG)

def tearDownModule():
    stopServices()
    global loghdlr
    if loghdlr:
        if rootlog:
            rootlog.removeHandler(loghdlr)
            loghdlr.flush()
            loghdlr.close()
        loghdlr = None
    tmpdir.cleanup()


class TestInitupdCommand(test.TestCase):

    def setUp(self):
        self.tempdir = tempfile.TemporaryDirectory(prefix="work.", dir=tmpdir.name)
        self.workdir = Path(self.tempdir.name)

        self.cfg = {
            'publish_service': {
                'service_endpoint': "http://localhost:9992/pdp/pdp0",
                'auth': { 'auth_key': 'NCNRTOKEN' }
            }
        }

        argparser = cmd.define_prog_opts("pdrpub", "", None)
        self.cmd = cmd.PDRPubSuite("pdrpub", self.cfg, argparser)
        self.cmd.load_subcommand(delete)
        self.pdpcli = PDPPublishingClient(self.cfg['publish_service'])

    def tearDown(self):
        self.tempdir.cleanup()

        workdir = Path(tmpdir.name) 
        statdir = workdir/'publish'/'pdp0'/'status'
        if statdir.exists():     # may not due to server delay
            for sf in [f for f in statdir.iterdir() if f.name.endswith(".json")]:
                if sf.is_file():
                    sf.unlink()
        sipdir = workdir/'publish'/'pdp0'/'sipbags'
        if sipdir.exists():     # may not due to server delay
            for sip in [f for f in sipdir.iterdir() if f.is_dir()]:
                shutil.rmtree(sip)

    def test_parse(self):
        args = self.cmd.parse_args(f"-q delete sip -r".split())
        self.assertEqual(args.sip, "sip")
        self.assertIsNone(args.sipid)
        self.assertTrue(args.rm)

        args = self.cmd.parse_args(f"-q delete -I mds3:8888 sip.json".split())
        self.assertEqual(args.sip, "sip.json")
        self.assertEqual(args.sipid, "mds3:8888")
        self.assertFalse(args.rm)

    def test_delete_keep(self):
        locsip = Path(self.tempdir.name)/"sip.json"
        self.assertFalse(locsip.exists())
        args = self.cmd.parse_args(f"-q delete {str(locsip)}".split())
        with self.assertRaises(delete.CommandFailure):
            self.cmd.execute(args, self.cfg)

        # first create a remote SIP
        pdpsrvdir = Path(tmpdir.name)/"publish"/"pdp0"
        nerd = read_nerd(ncnrnerd)
        sipid = nerd.get("pdr:sipid") or nerd.get("@id")
        self.pdpcli.create_sip(nerd)
        srvsip = pdpsrvdir/"sipbags"/sipid
        self.assertTrue(srvsip.is_dir())

        locsip = Path(self.tempdir.name)/"sip.json"
        self.assertFalse(locsip.exists())
        nerdm = self.pdpcli.get_sip(sipid)
        rmkeys = [k for k in nerd.keys() if k.startswith("pdr:") and k not in ["pdr:sipid", "pdr:aipid"]]
        for k in rmkeys:
            del nerd[k]
        write_json(nerdm, locsip)
        self.assertTrue(locsip.exists())

        # -I SIPID SIP not allowed if SIP exists
        args = self.cmd.parse_args(f"-q delete -I {sipid} {str(locsip)}".split())
        with self.assertRaises(delete.CommandFailure):
            self.cmd.execute(args, self.cfg)

        args = self.cmd.parse_args(f"-q delete {str(locsip)}".split())
        self.cmd.execute(args, self.cfg)
        self.assertTrue(locsip.exists())
        self.assertFalse(srvsip.is_dir())

        with self.assertRaises(delete.SIPNotFoundError):
            self.pdpcli.get_status(sipid)

    def test_delete_rm(self):
        # first create a remote SIP
        pdpsrvdir = Path(tmpdir.name)/"publish"/"pdp0"
        nerd = read_nerd(ncnrnerd)
        sipid = nerd.get("pdr:sipid") or nerd.get("@id")
        self.pdpcli.create_sip(nerd)
        srvsip = pdpsrvdir/"sipbags"/sipid
        self.assertTrue(srvsip.is_dir())

        locsip = Path(self.tempdir.name)/"sip.json"
        self.assertFalse(locsip.exists())
        nerdm = self.pdpcli.get_sip(sipid)
        rmkeys = [k for k in nerd.keys() if k.startswith("pdr:") and k not in ["pdr:sipid", "pdr:aipid"]]
        for k in rmkeys:
            del nerd[k]
        write_json(nerdm, locsip)
        self.assertTrue(locsip.exists())

        args = self.cmd.parse_args(f"-q delete -r {str(locsip)}".split())
        self.cmd.execute(args, self.cfg)
        self.assertFalse(locsip.exists())
        self.assertFalse(srvsip.is_dir())

        with self.assertRaises(delete.SIPNotFoundError):
            self.pdpcli.get_status(sipid)

    def test_delete_byid(self):
        # first create a remote SIP
        pdpsrvdir = Path(tmpdir.name)/"publish"/"pdp0"
        nerd = read_nerd(ncnrnerd)
        sipid = nerd.get("pdr:sipid") or nerd.get("@id")
        self.pdpcli.create_sip(nerd)
        srvsip = pdpsrvdir/"sipbags"/sipid
        self.assertTrue(srvsip.is_dir())

        locsip = Path(self.tempdir.name)/"sip.json"
        self.assertFalse(locsip.exists())

        args = self.cmd.parse_args(f"-q delete {str(locsip)}".split())
        with self.assertRaises(delete.CommandFailure):
            self.cmd.execute(args, self.cfg)

        args = self.cmd.parse_args(f"-q delete -r -I {sipid} {str(locsip)}".split())
        self.cmd.execute(args, self.cfg)
        self.assertFalse(locsip.exists())
        self.assertFalse(srvsip.is_dir())

        with self.assertRaises(delete.SIPNotFoundError):
            self.pdpcli.get_status(sipid)

        
        

        
        

if __name__ == '__main__':
    test.main()

        

