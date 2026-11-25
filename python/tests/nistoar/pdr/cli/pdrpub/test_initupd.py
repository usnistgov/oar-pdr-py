"""
test common pubpdr command functions
"""
import os, sys, logging, argparse, pdb, time, json, shutil, tempfile, re
import unittest as test
from unittest import mock
from pathlib import Path

from nistoar.pdr.cli.pdrpub import cmd, initupd
from nistoar.pdr.public.sim import repo
from nistoar.pdr.utils.io import read_nerd
import nistoar.pdr.preserve.bagit.builder as bldr

tmpdir = tempfile.TemporaryDirectory(prefix="_test_publish.")
testdir = Path(__file__).parents[0]
pdrdir = Path(__file__).resolve().parents[2]
datadir = pdrdir / "preserve" / "data"
rmmdir = pdrdir / "describe" / "data" / "rmm-test-archive"
storedir = pdrdir / "distrib" / "data"
basedir = pdrdir.parents[3]
ormdir = basedir / "metadata"
assert storedir.is_dir()

uwsgiscript = repo.__file__
port = 9991
prefixes = ["10.88434", "10.88888"]
arkpre = re.compile(r'^ark:/\d+/')

uwsgi_opts = "--plugin python3"
if os.environ.get("OAR_UWSGI_OPTS") is not None:
    uwsgi_opts = os.environ['OAR_UWSGI_OPTS']

def startServices(authmeth=None):
    tdir = tmpdir.name
    srvport = port
    pidfile = os.path.join(tdir,"simsrv"+str(srvport)+".pid")
    
    cmd = "uwsgi --daemonize {0} {1} --http-socket :{2} --set-ph readonly=False " \
          "--wsgi-file {3} --pidfile {4} --set-ph bagdir={5} --set-ph archive_dir={6} " \
          "--set-ph baseurl=http://localhost:{2}/"
    cmd = cmd.format(os.path.join(tdir,"simreposrv.log"), uwsgi_opts, srvport,
                     uwsgiscript, pidfile, storedir, rmmdir)
    os.system(cmd)

def stopServices():
    tdir = tmpdir.name
    srvport = port

    pidfile = os.path.join(tdir,"simsrv"+str(srvport)+".pid")
    if os.path.exists(pidfile):
        cmd = "uwsgi --stop {0}".format(pidfile)
        # print(cmd)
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
        self.cachedir = self.workdir/'headbags'
        if not self.cachedir.exists():
            self.cachedir.mkdir()

        self.cfg = {
            'sip_bags_dir': self.workdir,
            'repo_access': {
                'distrib_service': {
                    'service_endpoint': "http://localhost:9991/ds/"
                },
                'metadata_service': {
                    'service_endpoint': "http://localhost:9991/"
                },
                "store_dir": str(storedir),
                'restricted_store_dir': str(storedir),
                'headbag_cache': str(self.cachedir)
            },
            'publish_service': {
                'service_endpoint': "https://pdr.net/pdp/pdp0",
                'auth': { 'auth_key': 'DRAFTTOKEN' }
            }
        }

        argparser = cmd.define_prog_opts("pdrpub", "", None)
        self.cmd = cmd.PDRPubSuite("pdrpub", self.cfg, argparser)
        self.cmd.load_subcommand(initupd)

    def tearDown(self):
        self.tempdir.cleanup()

    def test_parse(self):
        args = self.cmd.parse_args(f"-q -C pdp1 initupd -G -t {str(self.cachedir)} -A mds2-8888 {str(self.workdir)}/sip".split())

        self.assertEqual(args.id, "mds2-8888")
        self.assertTrue(args.is_aipid)
        self.assertFalse(args.is_pdrid)
        self.assertEqual(args.dest, str(self.workdir/'sip'))
        self.assertEqual(args.tmpdir, str(self.cachedir))
        self.assertTrue(args.skip_sip_check)
        self.assertEqual(args.conv, "pdp1")

        args = self.cmd.parse_args(f"-q initupd mds2-8888 {str(self.workdir)}/sip".split())

        self.assertEqual(args.id, "mds2-8888")
        self.assertFalse(args.is_aipid)
        self.assertFalse(args.is_pdrid)
        self.assertEqual(args.dest, str(self.workdir/'sip'))
        self.assertIsNone(args.tmpdir)
        self.assertFalse(args.skip_sip_check)
        
        args = self.cmd.parse_args(f"-q initupd mds2-8888".split())

        self.assertEqual(args.id, "mds2-8888")
        self.assertFalse(args.is_aipid)
        self.assertFalse(args.is_pdrid)
        self.assertIsNone(args.dest)
        self.assertIsNone(args.tmpdir)
        self.assertFalse(args.skip_sip_check)

    def test_determine_sipid(self):
        self.assertEqual(initupd.determine_sipid("mds2-3205"), "mds2:3205")
        self.assertEqual(initupd.determine_sipid("mds3-5205"), "mds3:5205")
        self.assertEqual(initupd.determine_sipid("mds3-5205-vx"), "mds3:5205-vx")
        self.assertEqual(initupd.determine_sipid("mds0is2832"), "mds0is2832")
        self.assertEqual(initupd.determine_sipid("19A9D7193F868BDDE0531A57068151D21431"), "mds2:1431")
        self.assertEqual(initupd.determine_sipid("19A9D7193F868BDDE0531A57068151DF243"), "mds2:0243")

        
    def test_aipid(self):
        obag = self.workdir/'sip'
        args = self.cmd.parse_args(f"-q initupd -G -A mds2-7223 {str(obag)}".split())
        self.cmd.execute(args, self.cfg)
        self.assertTrue(obag.is_dir())
        self.assertTrue((obag/"metadata").is_dir())
        self.assertTrue((obag/"data").is_dir())
        self.assertEqual(len(list((obag/'data').iterdir())), 0)
        nerd = read_nerd(obag/"metadata"/"nerdm.json")
        self.assertEqual(nerd.get("@id"), "ark:/88434/mds2-7223")
        self.assertEqual(nerd.get("pdr:sipid"), "mds2:7223")
        self.assertEqual(nerd.get("pdr:aipid"), "mds2-7223")
        
    def test_pdrid(self):
        obag = self.workdir/'sip'
        args = self.cmd.parse_args(f"-q initupd -G -P ark:/88434/mds2-7223 {str(obag)}".split())
        self.cmd.execute(args, self.cfg)
        self.assertTrue(obag.is_dir())
        self.assertTrue((obag/"metadata").is_dir())
        self.assertTrue((obag/"data").is_dir())
        self.assertEqual(len(list((obag/'data').iterdir())), 0)
        nerd = read_nerd(obag/"metadata"/"nerdm.json")
        self.assertEqual(nerd.get("@id"), "ark:/88434/mds2-7223")
        self.assertEqual(nerd.get("pdr:sipid"), "mds2:7223")
        self.assertEqual(nerd.get("pdr:aipid"), "mds2-7223")

    def test_tojson(self):
        onerd = self.workdir/'sip.json'
        args = self.cmd.parse_args(f"-q initupd -G -P ark:/88434/mds2-7223 {str(onerd)}".split())
        self.cmd.execute(args, self.cfg)
        self.assertTrue(onerd.is_file())
        nerd = read_nerd(onerd)
        self.assertEqual(nerd.get("@id"), "ark:/88434/mds2-7223")
        self.assertEqual(nerd.get("pdr:sipid"), "mds2:7223")
        self.assertEqual(nerd.get("pdr:aipid"), "mds2-7223")
        self.assertEqual(len(nerd.get('components', [])), 4)

    def test_withcheck(self):
        # first fire up PDP service
        workdir = self.workdir / "publish"
        workdir.mkdir()
        submitted = Path(workdir) / 'submitted'
        bagparent = Path(workdir) / 'sipbags'
        bgrcfg = {
            "bag_builder": {
                "validate_id": True,
                "init_bag_info": {
                    'NIST-BagIt-Version': "X.3",
                    "Organization-Address": ["100 Bureau Dr.",
                                             "Gaithersburg, MD 20899"]
                },
                "ensure_nerdm_type_on_add": bldr.NERDM_SCH_ID_BASE + "v0.7"
            },
            "finalize": {},
            "doi_naan": "10.18434",
            "repo_base_url": "https://test.pdr.net/"
        }
        
        pdp0cfg = {
            "clients": {
                "ncnr": {
                    "default_shoulder": "ncnr0",
                    "localid_provider": True,
                    "auth_key": "NCNRdev"
                },
                "default": {
                    "default_shoulder": "pdp0",
                    "localid_provider": False,
                    "auth_key": "MIDASdev"
                }
            },
            "shoulders": {
                "ncnr0": {
                    "allowed_clients": [ "ncnr" ],
                    "bagger": {
                        "override_config_for": "pdp0",
                        "factory_function": "nistoar.pdr.publish.service.pdp.PDPBaggerFactory"
                    },
                    "id_minter": {
                        "naan": "88434",
                        "based_on_sipid": True,
                        "sequence_start": 21
                    }
                },
                "pdp0": {
                    "allowed_clients": [ "test" ],
                    "bagger": bgrcfg,
                    "id_minter": {
                        "naan": "88434",
                        "sequence_start": 17
                    }
                }
            }
        }

        cfg = {
            'working_dir': str(workdir),
            'repo_access': self.cfg['repo_access'], 
            'authorized': [
                {
                    "auth_key": "NCNRTOKEN",
                    "user":     "gurn",
                    "client":    "ncnr"
                },
                {
                    "auth_key": "DRAFTTOKEN",
                    "user":     "draft",
                    "client":    "test"
                }
            ],
            'conventions': {
                'pdp0': pdp0cfg
            }
        }

        tdir = self.tempdir.name
        uwsgifile = os.path.join(tdir, "pdp-uwsgi.py")
        with open(uwsgifile, 'w') as fd:
            fd.write("from nistoar.pdr.publish.service import wsgi\n\n")
            fd.write("true = True\nfalse = False\n")
            fd.write("cfg = ")
            json.dump(cfg, fd, indent=2)
            fd.write("\n\n")
            fd.write("application = wsgi.app(cfg, base_ep='/pdp/')\n")
            
        srvport = port+1
        pidfile = os.path.join(tdir,"pdpsrv"+str(srvport)+".pid")
        cmd = "uwsgi --daemonize {0} {1} --http-socket :{2} --wsgi-file {3} --pidfile {4} " \
              .format(os.path.join(tdir, "pdpsrv.log"), uwsgi_opts, srvport, uwsgifile, pidfile)
        os.system(cmd)

        # now run the command with a pdp check
        try:
            obag = self.workdir/'mds2-7223'
            args = self.cmd.parse_args(f"-q -w {str(self.workdir)} -P http://localhost:{srvport}/pdp/pdp0 initupd -A mds2-7223".split())
            self.cmd.execute(args, self.cfg)
            self.assertTrue(obag.is_dir())
            self.assertTrue((obag/"metadata").is_dir())
            self.assertTrue((obag/"data").is_dir())
            self.assertEqual(len(list((obag/'data').iterdir())), 0)
            nerd = read_nerd(obag/"metadata"/"nerdm.json")
            self.assertEqual(nerd.get("@id"), "ark:/88434/mds2-7223")
            self.assertEqual(nerd.get("pdr:sipid"), "mds2:7223")
            self.assertEqual(nerd.get("pdr:aipid"), "mds2-7223")
        finally:
            if os.path.exists(pidfile):
                cmd = "uwsgi --stop {0}".format(pidfile)
                os.system(cmd)
                time.sleep(1)
        

if __name__ == '__main__':
    test.main()
