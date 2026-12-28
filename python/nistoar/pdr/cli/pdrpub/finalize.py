"""
A pdrpub subcommand used for submitting an SIP registered with the publishing service for 
preservation and publication.
"""
import logging, argparse, os, shutil, tempfile, re
from typing import Mapping
from logging import Logger
from pathlib import Path

from nistoar.base.config import ConfigurationException
from nistoar.pdr.utils.cli import CommandFailure, explain
from nistoar.pdr.utils.io import write_json, read_nerd
from nistoar.pdr.exceptions import IDNotFound, PDRServerError
from nistoar.pdr.cli.pdrpub import comm as pdrpub
from nistoar.pdr.preserve.bagit.builder import BagBuilder
from nistoar.base.config import NORMAL
from nistoar.pdr.publish import (SIPNotFoundError, UnauthorizedPublishingRequest, 
                                 PDRServiceException, SIPConflictError, SIPValidationFailure)

default_name = "finalize"
help = "submit a prepared SIP for preservation and publication"
description = \
"""
This command tells the publishing service to assume that no more updates will be made to the SIP 
and make final any changes necessary for final publication.  The finalized version of the SIP is 
cached locally.  This optional step gives you one last look at what will get published before 
committing it with the 'publish' command.  If this command is not run explicitly, it will be 
applied implicitly via the 'publish' command.  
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

    p.add_argument("sip", metavar="DIRorJSONFILE", type=str, 
                   help="the path to the local representation of the SIP.  If the name ends with '.json', "+
                        "it refers a single NERDm JSON file with DIRorJSONFILE. "+
                        "Otherwise, it must refer to an SIP metadata bag directory.")
    p.add_argument("sipid", metavar="SIPID", type=str, nargs='?',
                   help="the identifier that the publishing services knows the SIP by.  This is only "+
                        "required if DIRorJSONFILE refers to a JSON file that does not exist yet.  "+
                        "If not provided, the SIPID will be extracted from the local cache of the SIP "+
                        "(referred to by DIRorJSONFILE)")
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

    if not os.path.exists(args.sip):
        if args.sip.endswith(".json") and args.sipid:
            log.warning("%s does not exist yet; will attempt to create it from the service", args.sip)
        else:
            raise CommandFailure(args.cmd,
                                 f"Local SIP not does not exist, yet (use initupd to create it)", 1)

    if not args.sipid:
        nerd = pdrpub.load_local_nerdm(args.sip, args.cmd)
        args.sipid = nerd.get("pdr:sipid")
        if not args.sipid:
            args.sipid = pdrpub.determine_sipid(nerd.get("pdr:aipid"))
    if not args.sipid:
        raise CommandFailure(args.cmd, "Unable to determine SIP ID; provide on command-line", 2)
    log = log.getChild(args.sipid)

    cli = pdrpub.create_pdp_client(args, config)
    try:
        nerd = cli.finalize(args.sipid)
    except SIPNotFoundError as ex:
        raise CommandFailure(args.cmd, f"{args.sipid}: SIP not found on server", 11)
    except SIPValidationFailure as ex:
        log.error(ex.explain())
        raise CommandFailure(args.cmd,
                             f"{args.sipid}: SIP errors must be fixed before it can be published", 1)
    except SIPConflictError as ex:
        raise CommandFailure(args.cmd, f"{args.sipid}: SIP cannot be finalized at this time: "+str(ex), 1)
    except UnauthorizedPublishingRequest as ex:
        raise CommandFailure(args.cmd, f"{args.sipid}: Not authorized (though authenticated)", 1)
    except PDRServiceException as ex:
        raise CommandFailure(args.cmd,
                             "Trouble accessing the publishing service: "+str(ex), 5) from ex
    except Exception as ex:
        raise CommandFailure(args.cmd, "Unexpected error while accessing the publishing service: "+
                             str(ex), 5) from ex

    pdrpub.update_local_sip(nerd, args.sip, log)

