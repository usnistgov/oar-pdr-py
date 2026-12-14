import os, sys, pdb, json, logging, re, tempfile
import unittest as test
from copy import deepcopy
import jwt

from nistoar.testing import *
from nistoar.web.auth import methods as auth
from nistoar.web.rest.base import make_agent_from_nistoar_claimset, Unauthenticated

tmpdir = tempfile.TemporaryDirectory(prefix="_test_auth.")
loghdlr = None
rootlog = None
def setUpModule():
    global loghdlr
    global rootlog
    rootlog = logging.getLogger()
    loghdlr = logging.FileHandler(os.path.join(tmpdir.name,"test_auth.log"))
    loghdlr.setLevel(logging.DEBUG)
    rootlog.addHandler(loghdlr)

def tearDownModule():
    global loghdlr
    if loghdlr:
        if rootlog:
            rootlog.removeHandler(loghdlr)
            loghdlr.flush()
            loghdlr.close()
        loghdlr = None
    tmpdir.cleanup()

class TestAuthFuncs(test.TestCase):

    def test_make_nistoar_agent_from_claimset(self):
        info = {"sub": "fed@nist.gov"}
        who = auth.make_agent_from_nistoar_claimset("midas", info, rootlog, [], "dmptool")
        self.assertEqual(who.vehicle, "midas")
        self.assertEqual(who.agent_class, "nist")
        self.assertEqual(who.actor, "fed")
        self.assertEqual(who.delegated, ("dmptool",))
        self.assertIsNone(who.get_prop("email"))

        info = {"subject": "fed@nist.gov"}
        who = auth.make_agent_from_nistoar_claimset("midas", info, rootlog, ["dmptool"])
        self.assertEqual(who.actor, "anonymous")
        self.assertEqual(who.vehicle, "midas")
        self.assertEqual(who.agent_class, "public")
        self.assertEqual(who.delegated, ("dmptool",))
        self.assertIsNone(who.get_prop("email"))

        info = {"sub": "fed", "userEmail": "fed@nist.gov", "OU": "61"}
        who = auth.make_agent_from_nistoar_claimset("midas", info, rootlog, ["dmptool"])
        self.assertEqual(who.vehicle, "midas")
        self.assertEqual(who.agent_class, "nist")
        self.assertEqual(who.actor, "fed")
        self.assertEqual(who.delegated, ("dmptool",))
        self.assertEqual(who.get_prop("email"), "fed@nist.gov")
        self.assertEqual(who.get_prop("OU"), "61")

        who = auth.make_agent_from_nistoar_claimset("midas", info, rootlog, ["dmptool"], "dmp")
        self.assertEqual(who.vehicle, "midas")
        self.assertEqual(who.agent_class, "nist")
        self.assertEqual(who.actor, "fed")
        self.assertEqual(who.delegated, ("dmptool", "dmp",))
        self.assertEqual(who.get_prop("email"), "fed@nist.gov")
        self.assertEqual(who.get_prop("OU"), "61")

    def test_authenticate_via_jwt(self):
        config = { "key": "XXXXX", "algorithm": "HS256", "require_expiration": False,
                   'client_agents': {'gurn': ['goob', 'gomer']},
                   'raise_on_anonymous': True, 'raise_on_invalid': True }
        req = {
            'REQUEST_METHOD': 'GET',
            'PATH_INFO': '/midas/dmp'
        }

        with self.assertRaises(auth.Unauthenticated):
            auth.authenticate_via_jwt("midas", req, config, rootlog, ['goob', 'gomer'], "dmptool")

        del config['raise_on_anonymous']
        who = auth.authenticate_via_jwt("midas", req, config, rootlog, ['goob', 'gomer'], "dmptool")
        self.assertEqual(who.agent_class, "public")
        self.assertEqual(who.actor, "anonymous")
        self.assertEqual(who.delegated, ('goob', 'gomer',))

        req['HTTP_AUTHORIZATION'] = "Bearer goober"  # bad token
        req['HTTP_OAR_CLIENT_ID'] = 'ark:/88434/tl0-0001'
        with self.assertRaises(auth.Unauthenticated):
            auth.authenticate_via_jwt("midas", req, config, rootlog, ['goob', 'gomer'], "dmptool")

        config['raise_on_invalid'] = False
        who = auth.authenticate_via_jwt("midas", req, config, rootlog, ['goob', 'gomer'], "dmptool")
        self.assertEqual(who.agent_class, "invalid")
        self.assertEqual(who.actor, "anonymous")
        self.assertEqual(who.delegated, ("goob", "gomer",))

        token = jwt.encode({"sub": "fed@nist.gov"}, config['key'], algorithm="HS256")
        req['HTTP_AUTHORIZATION'] = "Bearer "+token
        who = auth.authenticate_via_jwt("midas", req, config, rootlog, ['goob', 'gomer'], "dmptool")
        self.assertEqual(who.agent_class, "nist")
        self.assertEqual(who.actor, "fed")
        self.assertEqual(who.delegated, ("goob", "gomer", "dmptool",))
        self.assertIsNone(who.get_prop("email"))

        token = jwt.encode({"sub": "fed", "userEmail": "fed@nist.gov", "OU": "61"},
                           config['key'], algorithm="HS256")
        req['HTTP_AUTHORIZATION'] = "Bearer "+token
        who = auth.authenticate_via_jwt("midas", req, config, rootlog, ['goob', 'gomer'], "dmptool")
        self.assertEqual(who.agent_class, "nist")
        self.assertEqual(who.actor, "fed")
        self.assertEqual(who.delegated, ("goob", "gomer", "dmptool",))
        self.assertEqual(who.get_prop("email"), "fed@nist.gov")
        self.assertEqual(who.get_prop("OU"), "61")

        token = jwt.encode({"sub": "fed", "userEmail": "fed@nist.gov", "OU": "61",
                            "client_id": "ncnr:832-1/repo"},
                           config['key'], algorithm="HS256")
        req['HTTP_AUTHORIZATION'] = "Bearer "+token
        who = auth.authenticate_via_jwt("midas", req, config, rootlog, ['goob', 'gomer'], "dmptool")
        self.assertEqual(who.agent_class, "ncnr")
        self.assertEqual(who.actor, "fed")
        self.assertEqual(who.delegated, ("goob", "gomer", "ncnr:832-1/repo",))
        self.assertEqual(who.get_prop("email"), "fed@nist.gov")
        self.assertEqual(who.get_prop("OU"), "61")

    def test_authenticate_via_authkey(self):
        config = { "authorized": [{"auth_key": "XXXXX", "user": "oarop", "client": "dmptool"}],
                   'client_agents': {'gurn': ['goob', 'gomer']},
                   'raise_on_anonymous': True, 'raise_on_invalid': True }
        req = {
            'REQUEST_METHOD': 'GET',
            'PATH_INFO': '/midas/dmp'
        }
        with self.assertRaises(auth.Unauthenticated):
            auth.authenticate_via_authkey("midas", req, config, rootlog, ['goob', 'gomer'], "dmptool")

        config['raise_on_anonymous'] = False
        who = auth.authenticate_via_authkey("midas", req, config, rootlog, ['goob', 'gomer'], "dmptool")
        self.assertEqual(who.agent_class, "public")
        self.assertEqual(who.actor, "anonymous")
        self.assertEqual(who.delegated, ('goob', 'gomer', 'dmptool',))
        self.assertIsNone(who.get_prop("email"))

        req['HTTP_AUTHORIZATION'] = "Bearer goober"   # bad key
        with self.assertRaises(auth.Unauthenticated):
            auth.authenticate_via_authkey("midas", req, config, rootlog, ['goob', 'gomer'], "dmptool")

        del config['raise_on_invalid']
        who = auth.authenticate_via_authkey("midas", req, config, rootlog, ['goob', 'gomer'], "dmptool")
        self.assertEqual(who.agent_class, "invalid")
        self.assertEqual(who.actor, "anonymous")
        self.assertEqual(who.delegated, ('goob', 'gomer', 'dmptool',))

        req['HTTP_AUTHORIZATION'] = "XXXXX"
        who = auth.authenticate_via_authkey("midas", req, config, rootlog, ['goob', 'gomer'], "dmptool")
        self.assertEqual(who.agent_class, "public")
        self.assertEqual(who.actor, "anonymous")
        self.assertEqual(who.delegated, ('goob', 'gomer', 'dmptool',))
        self.assertIsNone(who.get_prop("email"))

        req['HTTP_AUTHORIZATION'] = "Bearer XXXXX"
        who = auth.authenticate_via_authkey("midas", req, config, rootlog, ['goob', 'gomer'], "dmptool")
        self.assertEqual(who.agent_class, "dmptool")
        self.assertEqual(who.actor, "oarop")
        self.assertEqual(who.delegated, ("goob", "gomer", "dmptool",))
        self.assertIsNone(who.get_prop("email"))
        
    def test_authenticate_via_proxy_x509(self):
        # Note: HTTP_X_CLIENT_CN now ignored
        req = {
            "HTTP_X_CLIENT_VERIFY": "SUCCESS",
            "HTTP_X_CLIENT_CN": "nistr:curator",
            "HTTP_X_CLIENT_DN": "O=NIST/CN=nistr:curator/emailAddress=curator@nist.gov"
        }

        who = auth.authenticate_via_proxy_x509("service", req, {}, rootlog)
        self.assertEqual(who.vehicle, "service")
        self.assertEqual(who.actor, "nistr")
        self.assertEqual(who.actor_type, who.USER)
        self.assertEqual(who.agent_class, "curator")
        self.assertEqual(who.groups, ('curator',))
        self.assertEqual(who.delegated, ('(unknown)',))

        req['HTTP_X_CLIENT_CN'] = 'nistr'
        req['HTTP_X_CLIENT_DN'] = 'emailAddress=curator@nist.gov,CN=nistr,O=NIST'
        req['HTTP_X_CLIENT_ISSUER'] = 'O=NIST,OU=RDCO,CN=PDR App,emailAddress=datasupport@nist.gov'
        authcfg = {'auto_classes': ['public'], 'issuer_dn': req['HTTP_X_CLIENT_ISSUER']}
        who = auth.authenticate_via_proxy_x509("pdp", req, authcfg, rootlog, ['csh'], 'pdrpub')
        self.assertEqual(who.vehicle, "pdp")
        self.assertEqual(who.actor, "nistr")
        self.assertEqual(who.actor_type, who.AUTO)
        self.assertEqual(who.agent_class, "public")
        self.assertEqual(who.groups, ('public',))
        self.assertEqual(who.delegated, ('csh', 'pdrpub',))

        req['HTTP_X_CLIENT_VERIFY'] = "FAILED: certificate expired"
        who = auth.authenticate_via_proxy_x509("pdp", req, {}, rootlog, ['csh'], 'pdrpub')
        self.assertEqual(who.vehicle, "pdp")
        self.assertEqual(who.actor, "anonymous")
        self.assertEqual(who.actor_type, who.UNKN)
        self.assertEqual(who.agent_class, "public")
        self.assertEqual(who.groups, ('public',))
        self.assertEqual(who.delegated, ('csh', 'pdrpub',))
        
        with self.assertRaises(auth.Unauthenticated):
            auth.authenticate_via_proxy_x509("pdp", req, {'raise_on_anonymous': True},
                                             rootlog, ['csh'], 'pdrpub')

        # Fail because issuer does not match
        req['HTTP_X_CLIENT_VERIFY'] = "SUCCESS"
        req['HTTP_X_CLIENT_ISSUER'] = 'O=NIST,OU=RDCO,CN=PDR DiffApp,emailAddress=datasupport@nist.gov'
        who = auth.authenticate_via_proxy_x509("pdp", req, authcfg, rootlog, ['csh'], 'pdrpub')
        self.assertEqual(who.vehicle, "pdp")
        self.assertEqual(who.actor, "anonymous")
        self.assertEqual(who.actor_type, who.UNKN)
        self.assertEqual(who.agent_class, "public")
        self.assertEqual(who.groups, ('public',))
        self.assertEqual(who.delegated, ('csh', 'pdrpub',))

        del req['HTTP_X_CLIENT_VERIFY']
        who = auth.authenticate_via_proxy_x509("pdp", req, {}, rootlog, ['csh'], 'pdrpub')
        self.assertEqual(who.vehicle, "pdp")
        self.assertEqual(who.actor, "anonymous")
        self.assertEqual(who.actor_type, who.UNKN)
        self.assertEqual(who.agent_class, "public")
        self.assertEqual(who.groups, ('public',))
        self.assertEqual(who.delegated, ('csh', 'pdrpub',))

    

if __name__ == '__main__':
    test.main()
        
        
