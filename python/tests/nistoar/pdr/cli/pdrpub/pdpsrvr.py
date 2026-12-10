"""
provides common functions used while testing pdrpub commands.
"""
import json, os
from pathlib import Path

import nistoar.pdr.preserve.bagit.builder as bldr

def make_pdp_uwsgi_script(workdir: Path, storedir: Path):
    """
    write a uwsgi script suitable for testing to a file so that it can loaded by uwsgi.
    """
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
            'landing_page_service': {
                'service_endpoint': "https://pdr.net/od/id"
            },
            "store_dir": str(storedir),
            'restricted_store_dir': str(storedir),
            'headbag_cache': str(cachedir)
        },
        'authentication': {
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
            ]
        },
        'conventions': {
            'pdp0': pdp0cfg
        }
    }

    uwsgifile = workdir/"pdp-uwsgi.py"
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

