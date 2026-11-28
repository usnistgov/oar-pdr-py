"""
test pdrpub command initupd
"""
import os, sys, logging, argparse, pdb, time, json, shutil, tempfile, re
import unittest as test
from unittest import mock
from pathlib import Path

from nistoar.pdr.cli.pdrpub import cmd, refresh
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

port = 9991
uwsgi_opts = "--plugin python3"
if os.environ.get("OAR_UWSGI_OPTS") is not None:
    uwsgi_opts = os.environ['OAR_UWSGI_OPTS']

def make_pdp_uwsgi_script():
    workdir = Path(tmpdir.name) 
    # workdir.mkdir()
    cachedir = workdir / 'hbcache'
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
                    "sequence_start": 21,
                    "add_check_digit": False
                }
            },
            "pdp0": {
                "allowed_clients": [ "test" ],
                "bagger": bgrcfg,
                "id_minter": {
                    "naan": "88434",
                    "sequence_start": 17,
                    "add_check_digit": False
                }
            }
        }
    }

    cfg = {
        'working_dir': str(workdir),
        'repo_access': {
            'distrib_service': {
                'service_endpoint': "http://localhost:9991/ds/"
            },
            'metadata_service': {
                'service_endpoint': "http://localhost:9991/"
            },
            "store_dir": str(storedir),
            'restricted_store_dir': str(storedir),
            'headbag_cache': str(cachedir)
        },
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

    tdir = tmpdir.name
    uwsgifile = os.path.join(tdir, "pdp-uwsgi.py")
    with open(uwsgifile, 'w') as fd:
        fd.write("import sys\n")
        fd.write("from nistoar.pdr.publish.service import wsgi\n\n")
        fd.write("true = True\nfalse = False\n")
        fd.write("cfg = ")
        json.dump(cfg, fd, indent=2)
        fd.write("\n\n")
        fd.write("application = wsgi.app(cfg, base_ep='/pdp/')\n")
        fd.write("print('pdp0 work dir: '+application.svcapps['pdp0'].cfg['working_dir'], file=sys.stderr)\n")

    return uwsgifile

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
    uwsgiscript = make_pdp_uwsgi_script()
    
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
        self.cmd.load_subcommand(refresh)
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
        args = self.cmd.parse_args(f"-q refresh sip mds2:8888".split())
        self.assertEqual(args.sip, "sip")
        self.assertEqual(args.sipid, "mds2:8888")

        args = self.cmd.parse_args(f"-q refresh sip.json".split())
        self.assertEqual(args.sip, "sip.json")
        self.assertIsNone(args.sipid)

    def test_refresh_file(self):
        # first create a remote SIP
        pdpsrvdir = Path(tmpdir.name)/"publish"/"pdp0"
        nerd = read_nerd(ncnrnerd)
        sipid = nerd.get("pdr:sipid") or nerd.get("@id")
        self.pdpcli.create_sip(nerd)
        srvsip = pdpsrvdir/"sipbags"/sipid
        self.assertTrue(srvsip.is_dir())

        locsip = Path(self.tempdir.name)/"sip.json"
        self.assertFalse(locsip.exists())
        
        args = self.cmd.parse_args(f"-q refresh {str(locsip)} {sipid}".split())
        self.cmd.execute(args, self.cfg)
        self.assertTrue(locsip.is_file())

        nerd = read_nerd(locsip)
        self.assertEqual(nerd['pdr:sipid'], sipid)
        aipid = re.sub(r':', '-', sipid)
        self.assertEqual(nerd['pdr:aipid'], aipid)
        self.assertEqual(nerd['@id'], "ark:/88434/"+aipid)

        nerd["title"] = "Particle Man, Particle Man"
        write_json(nerd, locsip)

        args = self.cmd.parse_args(f"-q refresh {str(locsip)}".split())
        self.cmd.execute(args, self.cfg)
        self.assertTrue(locsip.is_file())

        nerd = read_nerd(locsip)
        self.assertEqual(nerd['pdr:sipid'], sipid)
        aipid = re.sub(r':', '-', sipid)
        self.assertEqual(nerd['pdr:aipid'], aipid)
        self.assertEqual(nerd['@id'], "ark:/88434/"+aipid)
        self.assertNotEqual(nerd['title'], "Particle Man, Particle Man")
        
    def test_refresh_bag(self):
        # first create a remote SIP
        pdpsrvdir = Path(tmpdir.name)/"publish"/"pdp0"
        nerd = read_nerd(ncnrnerd)
        sipid = nerd.get("pdr:sipid") or nerd.get("@id")
        self.pdpcli.create_sip(nerd)
        srvsip = pdpsrvdir/"sipbags"/sipid
        self.assertTrue(srvsip.is_dir())

        # make a local copy that can be refreshed
        locsip = Path(self.tempdir.name)/"sip"
        shutil.copytree(srvsip, locsip)

        # change local metadata
        bagbldr = bldr.BagBuilder.forBag(locsip)
        self.assertTrue(os.path.isdir(bagbldr.bagdir))
        bagbldr.update_metadata_for('', {'title': 'Particle Man, Particle Man'})
        nerd = bagbldr.bag.nerd_metadata_for('')
        self.assertEqual(nerd['title'], 'Particle Man, Particle Man')

        # now refresh from server
        args = self.cmd.parse_args(f"-q refresh {str(locsip)}".split())
        self.cmd.execute(args, self.cfg)
        self.assertTrue(locsip.is_dir())

        nerd = bagbldr.bag.nerd_metadata_for('')
        self.assertNotEqual(nerd['title'], 'Particle Man, Particle Man')
        
        
        

        
        

if __name__ == '__main__':
    test.main()
