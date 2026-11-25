"""
A pdrpub subcommand used for initializing an update to a DAP SIP
"""
import logging, argparse, os, shutil, tempfile, re
from copy import deepcopy
from typing import Mapping
from logging import Logger
from pathlib import Path

from nistoar.base.config import ConfigurationException
from nistoar.pdr.utils.cli import CommandFailure, explain
from nistoar.pdr.utils.io import write_json
from nistoar.pdr.exceptions import IDNotFound, PDRServerError
from nistoar.pdr.publish.bagger.prepupd import UpdatePrepService
from nistoar.pdr.constants import ARK_NAAN, ARK_PFX_PAT
from nistoar.pdr.describe import rmm
from nistoar.pdr.cli.pdrpub import comm as pdrpub
from nistoar.pdr.publish.cmd import prepupd
from nistoar.pdr.preserve.bagit.bag import NISTBag

arkpfxre = re.compile(ARK_PFX_PAT)

default_name = "initupd"
help = "create a local SIP as the basis for an update to a DAP"
description = \
"""creates a local representation of a data asset publication (DAP) based on its last publication,
to serve as the basis of an update to that publication.  After making updates to it (e.g using the
``addtopics`` subcommand), you can submit it for publication (via the ``publish`` subcommand).
"""
def load_into(subparser: argparse.ArgumentParser, current_dests: list=None, as_cmd: str=None):
    """
    load this command into a CLI by defining the command's arguments and options.
    :param argparser.ArgumentParser subparser:  the argument parser instance to define this command's 
                                                interface into it 
    :param list current_dests:  a list of destination names for parameters that have already been 
                                defined
    :param str as_cmd:  the subcommand name assigned to the action provided by this module
    :rtype: None
    """
    p = subparser
    p.description = description
    p.cmd = as_cmd

    p.add_argument("id", metavar="ID", type=str, 
                   help="the identifier for the dataset to create an SIP bag for.  The intended type "
                        "of identifier can be set explicitly via the -A or -P options; without them, "
                        "an ID that starts with 'ark:/' is assumed to be a PDR ID; otherwise, it is "
                        "interpreted as its AIP ID")
    p.add_argument("dest", metavar="DIRorJSONFILE", type=str, nargs='?',
                   help="name of the local representation of the SIP.  If the name ends with '.json', "+
                        "the representation will be a single NERDm JSON file with DIRorJSONFILE as its "+
                        "name.  Otherwise, the name will be given to a local directory that will contain "+
                        "the representation composed of multiple files.  The latter version allows for "+
                        "more complex interactions while updating.  If not provided, the representation "+
                        "will be written to a directory named after the DAP's AIP identifier")
    p.add_argument("-A", "--aipid", action='store_true', dest='is_aipid',
                   help="the AIP identifier of the published dataset to create the bag for")
    p.add_argument("-P", "--pdrid", action='store_true', dest='is_pdrid',
                   help="the PDR identifier of the published dataset.  It must begin with "+
                        "'ark:/'")
    p.add_argument("-G", "--ignore-sip-state", action='store_true', dest='skip_sip_check',
                   help="skip a check to ensure that there isn't currently an open SIP registered " +
                        "with the PDP service")
    p.add_argument("-t", "--tmp-dir", metavar='DIR', type=str, dest='tmpdir',
                   help="a directory for temporary data needed while setting up the SIP.  If not "+
                        "provided, the value of the TMPDIR environment variable will be used (whose "+
                        "value defaults to /tmp)")
    p.add_argument("--cache-dir", metavar='DIR', type=str, dest='cachedir', help=argparse.SUPPRESS)
    p.add_argument("--output-dir", metavar='DIR', type=str, dest='outdir', help=argparse.SUPPRESS)
    p.add_argument("--bag-name", metavar='NAME', type=str, dest='bagname', help=argparse.SUPPRESS)
    p.add_argument("-M", "--metadata-svc-url", metavar='URL', type=str, dest='mdsvcurl',
                   help="the base URL for the Resource Metadata Manager service used to determine the "+
                        "most recent version of a dataset that has been released.  This will override "+
                        "the service endpoint provided in the configuration")
    p.add_argument("-D", "--distrib-svc-url",  metavar='URL', type=str, dest='distsvcurl',
                   help="the base URL for the Distribution Service used to pull the last published "+
                        "head bag from which to create the SIP bag for the next version.  This will "+
                        "override the service endpoint provided in the configuration")
    
    return None

def execute(args, config: Mapping=None, log: Logger=None):
    """
    execute this command: create the updatable SIP
    """
    if not log:
        log = logging.getLogger(default_name)
    if not config:
        config = {}

    if isinstance(args, list):
        # cmd-line arguments not parsed yet
        p = argparse.ArgumentParser()
        load_command(p)
        args = p.parse_args(args)

    if not args.tmpdir:
        args.tmpdir = os.environ.get('TMPDIR', '/tmp')
    if not os.path.isdir(args.tmpdir):
        raise CommandFailure(args.cmd, f"Temp space, {args.tmpdir}, does not exist as a directory", 4)

    # This implementation will adapt the implementation provided by the midasadm prepupd command
    # Prepping the arguments accordingly
    tmpdir = tempfile.TemporaryDirectory(dir=args.workdir, prefix=f"_{args.cmd}.")
    args.cachedir = tmpdir.name

    if not args.dest or not args.dest.endswith(".json"):
        # will create as directory
        odir = os.path.dirname(args.dest) if args.dest else args.workdir
        if not odir:
            odir = '.'
        args.outdir = os.path.abspath(odir)
        if args.dest:
            args.bagname = os.path.basename(args.dest)
    else:
        # will create as a JSON file (unpack in temp area)
        args.outdir = tmpdir.name

    prepupd.process_options(args, config)

    try:
        # unpack headbag for the last published version
        pdrid, aipid, version = prepupd.execute(args, config, log)
        sipid = determine_sipid(aipid)

        # figure out the name of the unpacked bag
        srcbag = args.outdir / (args.bagname or aipid)
        if not srcbag.is_dir():
            raise CommandFailure(args.cmd, f"Unexpected error: failed to unpack headbag at {srcbag}", 1)

        # now massage the output
        try:
            if str(args.outdir) == tmpdir.name:
                # create the output json file
                dest = args.dest or f"{aipid}.json"
                bag = NISTBag(srcbag)
                nerd = bag.nerdm_record(True)
                if nerd.get('pdr:sipid'):
                    sipid = nerd['pdr:sipid']
                else:
                    nerd['pdr:sipid'] = sipid
                if nerd.get('pdr:aipid'):
                    aipid = nerd['pdr:aipid']
                else:
                    nerd['pdr:aipid'] = aipid
                write_json(nerd, dest)

            else:
                # clean-up its contents
                for item in os.listdir(srcbag):
                    if item in ["metadata", "multibag"]:  # keep these
                        continue
                    path = srcbag/item
                    if path.is_file():
                        path.unlink()
                    elif path.is_dir():
                        shutil.rmtree(path)

                (srcbag/"data").mkdir()

                bag = NISTBag(srcbag)
                nerd = bag.nerd_metadata_for('', True)
                dowrite = False
                if nerd.get('pdr:sipid'):
                    sipid = nerd['pdr:sipid']
                else:
                    nerd['pdr:sipid'] = sipid
                    dowrite = True
                if nerd.get('pdr:aipid'):
                    sipid = nerd['pdr:aipid']
                else:
                    nerd['pdr:aipid'] = aipid
                    dowrite = True
                if dowrite:
                    write_json(nerd, bag.nerd_file_for(''))

        except CommandFailure:
            raise
        except Exception as ex:
            raise CommandFailure(args.cmd, f"Failed to prep SIP, {srcbag}: {str(ex)}", 1) from ex
    finally:
        tmpdir.cleanup()

    if not args.skip_sip_check and check_if_open(sipid, args, config):
        log.warning("SIP %s appears already to be registered with %s\n"
                    "  Consider running 'refresh' before 'submit' or 'publish'", sipid, args.conv)

def check_if_open(sipid, args, config):
    cli = pdrpub.create_pdp_client(args, config)

    try:
        return cli.sip_is_open(sipid)
    except PDRServerError as ex:
        raise CommandFailure(args.cmd, "Unable to fetch SIP status due to remote service error: "+
                             str(ex), 5) from ex
    except Exception as ex:
        raise CommandFailure(args.cmd, "Unexpected error while fetching SIP status: "+str(ex), 1) from ex

def determine_sipid(aipid):
    """
    construct an appropriate SIP identifier for the given AIP ID.  

    If an appropriately transformed ID can not be formed, the original AIP ID will be returned
    """
    m = re.search(r'^[0-9A-F]{32}(\d{3,4})$', aipid)
    if m:
        # this is an old-style UUID-based AIP ID
        recno = m.group(1)
        if len(recno) < 4:
            recno = "0"+recno
        return "mds2:"+recno

    if '-' in aipid:
        # PDR ID-derived AIP ID
        return re.sub(r'\-', ':', aipid, 1)

    return aipid

